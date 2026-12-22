"""Database schema and initialization"""
import json
import os
import re
import sqlite3
import shutil
import threading
import uuid
from pathlib import Path

from app_identity import app_data_dir
from utils.private_files import PRIVATE_FILE_MODE, write_private_json
from database.database_tags import DatabaseTerms
from database.reference_data_paths import BUNDLED_REFERENCE_DATABASE_PATH
from database.reference_library_schema import (
    init_observation_reference_uses_schema,
    init_reference_library_schema,
    register_measurement_contract,
)

_app_dir = app_data_dir()
DATABASE_PATH = _app_dir / "mushrooms.db"
REFERENCE_DATABASE_PATH = _app_dir / "reference_values.db"
SETTINGS_PATH = _app_dir / "app_settings.json"

DEFAULT_OBJECTIVES = {
    "100X": {
        "optics_type": "microscope",
        "magnification": 100.0,
        "na": 1.25,
        "objective_name": "Plan achro",
        "name": "100X/1.25 Plan achro",
        "microns_per_pixel": 0.0315,
        "notes": "Leica DM2000, Olympus MFT 1:1",
    },
}

_DEFAULT_MEASURE_CATEGORIES = [
    "Spores",
    "Field",
    "Basidia",
    "Pileipellis",
    "Pleurocystidia",
    "Cheilocystidia",
    "Caulocystidia",
    "Other",
]

_DEFAULT_CONTRAST_METHODS = [
    "Not_set",
    "BF",
    "DF",
    "DIC",
    "Oblique",
    "Phase",
    "HMC",
]

_DEFAULT_MOUNT_MEDIA = [
    "Not_set",
    "Water",
    "KOH",
    "NH3",
    "Glycerine",
    "L4",
]

_DEFAULT_STAIN_TYPES = [
    "Not_set",
    "Melzer",
    "Congo_Red",
    "Cotton_Blue",
    "Lactofuchsin",
    "Cresyl_Blue",
    "Trypan_Blue",
    "Chlorazol_Black_E",
]


def _format_objective_number(value, decimals: int = 2) -> str:
    if value is None:
        return ""
    try:
        number = float(value)
    except (TypeError, ValueError):
        return ""
    if abs(number - round(number)) < 1e-6:
        return str(int(round(number)))
    text = f"{number:.{max(0, decimals)}f}".rstrip("0").rstrip(".")
    return text


def format_objective_display(
    magnification,
    numerical_aperture,
    objective_name: str | None,
    optics_type: str | None = "microscope",
) -> str:
    optics = str(optics_type or "microscope").strip().lower()
    mag_text = _format_objective_number(magnification, decimals=2)
    na_text = _format_objective_number(numerical_aperture, decimals=2)
    base = ""
    if optics == "macro":
        if mag_text:
            base = f"1:{mag_text}"
        elif na_text:
            base = f"NA {na_text}"
    else:
        if mag_text and na_text:
            base = f"{mag_text}X/{na_text}"
        elif mag_text:
            base = f"{mag_text}X"
        elif na_text:
            base = f"NA {na_text}"
    name = (objective_name or "").strip()
    if name:
        return f"{base} {name}".strip()
    return base.strip()


def _parse_magnification(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    match = re.search(r"(\d+(?:\.\d+)?)", str(value))
    return float(match.group(1)) if match else None


def _parse_na(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    match = re.search(r"/\s*([0-9.]+)", str(value))
    return float(match.group(1)) if match else None


def _parse_objective_name(text: str | None) -> str | None:
    if not text:
        return None
    match = re.match(r"\s*(\d+(?:\.\d+)?)\s*[xX]\s*/\s*([0-9.]+)\s*(.*)$", str(text))
    if match:
        name = match.group(3).strip()
        return name or None
    return None


def _normalize_optics_type(value: str | None) -> str:
    text = str(value or "").strip().lower()
    if text in {"macro", "macro_lens", "macro lens", "camera"}:
        return "macro"
    return "microscope"


def _upgrade_objective_entry(key: str, obj: dict) -> tuple[dict, bool]:
    updated = False
    entry = dict(obj) if isinstance(obj, dict) else {}
    magnification = entry.get("magnification")
    na_value = entry.get("na") or entry.get("numerical_aperture")
    objective_name = entry.get("objective_name")
    legacy_name = entry.get("name")
    optics_type = _normalize_optics_type(entry.get("optics_type"))
    if entry.get("optics_type") != optics_type:
        entry["optics_type"] = optics_type
        updated = True

    parsed_mag = _parse_magnification(magnification)
    if parsed_mag is None:
        parsed_mag = _parse_magnification(key) or _parse_magnification(legacy_name)
    if parsed_mag is not None and parsed_mag != magnification:
        entry["magnification"] = parsed_mag
        updated = True

    parsed_na = _parse_na(na_value)
    if parsed_na is None:
        parsed_na = _parse_na(legacy_name)
    if parsed_na is not None and parsed_na != na_value:
        entry["na"] = parsed_na
        updated = True

    if not objective_name:
        parsed_name = _parse_objective_name(legacy_name)
        if parsed_name:
            entry["objective_name"] = parsed_name
            updated = True

    normalized_objective_name = str(entry.get("objective_name") or "")
    corrected_objective_name = re.sub(r"\bacrho\b", "achro", normalized_objective_name, flags=re.IGNORECASE)
    if corrected_objective_name != normalized_objective_name:
        entry["objective_name"] = corrected_objective_name
        updated = True

    display_name = format_objective_display(
        entry.get("magnification"),
        entry.get("na"),
        entry.get("objective_name"),
        entry.get("optics_type"),
    )
    if entry.get("objective_name"):
        if display_name and entry.get("name") != display_name:
            entry["name"] = display_name
            updated = True
    elif not entry.get("name") and display_name:
        entry["name"] = display_name
        updated = True

    return entry, updated


def _upgrade_objectives(objectives: dict) -> tuple[dict, bool]:
    if not isinstance(objectives, dict):
        return {}, False
    updated = False
    normalized = {}
    for key, obj in objectives.items():
        entry, changed = _upgrade_objective_entry(key, obj)
        if changed:
            updated = True
        normalized[key] = entry
    return normalized, updated


def objective_display_name(obj: dict, fallback_key: str | None = None) -> str:
    if not isinstance(obj, dict):
        return fallback_key or ""
    optics = _normalize_optics_type(obj.get("optics_type"))
    prefix = "Macro"
    objective_name = obj.get("objective_name")
    if objective_name:
        display = format_objective_display(
            obj.get("magnification"),
            obj.get("na"),
            objective_name,
            obj.get("optics_type"),
        )
        if display:
            return f"{prefix} • {display}" if optics == "macro" else display
    name = obj.get("name")
    if name:
        return f"{prefix} • {str(name)}" if optics == "macro" else str(name)
    fallback = str(fallback_key) if fallback_key is not None else ""
    if optics == "macro":
        return f"{prefix} • {fallback}" if fallback else prefix
    return fallback


def objective_sort_value(obj: dict, fallback_key: str | None = None) -> float:
    optics_group = 10000.0 if _normalize_optics_type(obj.get("optics_type") if isinstance(obj, dict) else None) == "macro" else 0.0
    if isinstance(obj, dict):
        mag = obj.get("magnification")
        parsed = _parse_magnification(mag)
        if parsed is not None:
            return optics_group + parsed
    parsed = _parse_magnification(fallback_key)
    return optics_group + (parsed if parsed is not None else 9999.0)


def resolve_objective_key(name: str | None, objectives: dict) -> str | None:
    if not name or not isinstance(objectives, dict):
        return None
    if name in objectives:
        return name
    normalized = str(name).strip()
    if not normalized:
        return None
    for key, obj in objectives.items():
        display = objective_display_name(obj, key)
        if display == normalized:
            return key
    # Case-insensitive match on display text
    lower_name = normalized.lower()
    for key, obj in objectives.items():
        display = objective_display_name(obj, key)
        if display and display.lower() == lower_name:
            return key
    mag = _parse_magnification(normalized)
    if mag is not None:
        matches = []
        for key, obj in objectives.items():
            obj_mag = _parse_magnification(obj.get("magnification"))
            if obj_mag is not None and abs(obj_mag - mag) < 1e-6:
                matches.append(key)
        if len(matches) == 1:
            return matches[0]
    return None


def get_app_dir() -> Path:
    return _app_dir


def get_objectives_path() -> Path:
    return _app_dir / "objectives.json"


def get_last_objective_path() -> Path:
    return _app_dir / "last_objective.json"


def load_objectives() -> dict:
    path = get_objectives_path()
    if path.exists():
        try:
            with open(path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            if isinstance(data, dict):
                upgraded, changed = _upgrade_objectives(data)
                if changed:
                    save_objectives(upgraded)
                return upgraded
        except (OSError, json.JSONDecodeError):
            pass
    path.parent.mkdir(parents=True, exist_ok=True)
    normalized, _changed = _upgrade_objectives(DEFAULT_OBJECTIVES)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(normalized, handle, indent=2)
    return dict(normalized)


def save_objectives(objectives: dict) -> None:
    path = get_objectives_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    normalized, _changed = _upgrade_objectives(objectives)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(normalized, handle, indent=2)

# Held for every write of app_settings.json, and by callers that read the
# settings, change them and save the whole dict back (hold it across all
# three). Without it two threads' updates interleave and one is lost: a sync
# worker saving its pull time could write back the Sporely Cloud tokens a
# sign-out had just cleared. Reentrant; held only for file I/O.
APP_SETTINGS_LOCK = threading.RLock()


def _load_app_settings() -> dict:
    # Read under the lock too: on Windows a file open for reading cannot be
    # replaced, so a write would fail while another thread reads.
    with APP_SETTINGS_LOCK:
        if not SETTINGS_PATH.exists():
            return {}
        try:
            with open(SETTINGS_PATH, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            return data if isinstance(data, dict) else {}
        except (OSError, json.JSONDecodeError):
            return {}

def get_app_settings() -> dict:
    return _load_app_settings()

def save_app_settings(settings: dict) -> None:
    """Write the settings file whole, readable by the owner only.

    The settings hold the cloud access and refresh tokens. Written to an
    owner-only temporary file and moved into place, so a reader on another
    thread never sees a half-written file (which reads as no settings) and
    the tokens are never readable by other accounts, not even mid-write.
    """
    with APP_SETTINGS_LOCK:
        SETTINGS_PATH.parent.mkdir(parents=True, exist_ok=True)
        target = Path(os.path.realpath(SETTINGS_PATH))  # a symlink's file, not the link
        temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        try:
            if temporary.exists():  # left by a crash, possibly with looser permissions
                temporary.unlink()
            # O_BINARY: on Windows a raw descriptor is text mode by default.
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
            descriptor = os.open(temporary, flags, PRIVATE_FILE_MODE)
            try:
                os.chmod(temporary, PRIVATE_FILE_MODE)  # whatever the umask
            except OSError:
                pass
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(settings, handle, indent=2)
            try:
                os.replace(temporary, target)
            except PermissionError:
                # Windows, when another program has the file open: write it
                # in place, as before (the copy goes first, to free its space).
                temporary.unlink()
                write_private_json(target, settings, indent=2)
        finally:
            if temporary.exists():
                temporary.unlink()

def update_app_settings(updates: dict) -> dict:
    with APP_SETTINGS_LOCK:
        settings = _load_app_settings()
        settings.update(updates)
        save_app_settings(settings)
        return settings

def get_database_path() -> Path:
    settings = _load_app_settings()
    folder = settings.get("database_folder")
    if folder:
        return Path(folder) / "mushrooms.db"
    path = settings.get("database_path")
    return Path(path) if path else DATABASE_PATH

def get_reference_database_path() -> Path:
    settings = _load_app_settings()
    folder = settings.get("database_folder")
    if folder:
        return Path(folder) / "reference_values.db"
    path = settings.get("reference_database_path")
    if path:
        return Path(path)
    return get_database_path().parent / "reference_values.db"


def get_bundled_reference_database_path() -> Path:
    return BUNDLED_REFERENCE_DATABASE_PATH

def get_images_dir() -> Path:
    settings = _load_app_settings()
    path = settings.get("images_dir")
    if path:
        return Path(path)
    return get_database_path().parent / "images"


def get_calibrations_dir() -> Path:
    """Get the directory for storing calibration images."""
    return get_images_dir() / "calibrations"

def get_connection():
    """Get a connection to the main observation database."""
    db_path = get_database_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=10)
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn

def get_reference_connection():
    """Get a connection to the reference values database."""
    ref_path = get_reference_database_path()
    ref_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(ref_path, timeout=10)
    conn.execute("PRAGMA busy_timeout = 5000")
    conn.execute("PRAGMA journal_mode = WAL")
    register_measurement_contract(conn)
    return conn

def _copy_reference_seed_rows(source_path: Path, target_path: Path) -> bool:
    if not source_path.exists():
        return False
    try:
        if source_path.resolve() == target_path.resolve():
            return False
    except FileNotFoundError:
        return False

    source_conn = sqlite3.connect(source_path)
    target_conn = sqlite3.connect(target_path)
    try:
        target_cursor = target_conn.cursor()
        target_cursor.execute("SELECT COUNT(*) FROM reference_values")
        if int(target_cursor.fetchone()[0] or 0) > 0:
            return False

        source_cursor = source_conn.cursor()
        source_cursor.execute(
            """
            SELECT name FROM sqlite_master
            WHERE type = 'table' AND name = 'reference_values'
            """
        )
        if not source_cursor.fetchone():
            return False

        source_columns = [row[1] for row in source_cursor.execute("PRAGMA table_info(reference_values)").fetchall()]
        target_columns = [row[1] for row in target_cursor.execute("PRAGMA table_info(reference_values)").fetchall()]
        columns = [column for column in source_columns if column in target_columns and column != "id"]
        if not columns:
            return False

        rows = source_cursor.execute(
            f"SELECT {', '.join(columns)} FROM reference_values ORDER BY id"
        ).fetchall()
        if not rows:
            return False

        placeholders = ", ".join("?" for _ in columns)
        target_cursor.executemany(
            f"INSERT INTO reference_values ({', '.join(columns)}) VALUES ({placeholders})",
            rows,
        )
        target_conn.commit()
        return True
    finally:
        source_conn.close()
        target_conn.close()


def init_reference_database(
    ref_path: Path | None = None,
    *,
    seed_from_bundle: bool = True,
    migrate_legacy: bool = True,
):
    """Initialize the reference values database."""
    ref_path = Path(ref_path) if ref_path is not None else get_reference_database_path()
    ref_path.parent.mkdir(parents=True, exist_ok=True)
    bundled_path = get_bundled_reference_database_path()
    if seed_from_bundle and bundled_path.exists():
        try:
            same_path = bundled_path.resolve() == ref_path.resolve()
        except FileNotFoundError:
            same_path = False
        if not same_path and not ref_path.exists():
            shutil.copy2(bundled_path, ref_path)

    conn = sqlite3.connect(ref_path)
    cursor = conn.cursor()

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS reference_values (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            genus TEXT NOT NULL,
            species TEXT NOT NULL,
            source TEXT,
            mount_medium TEXT,
            stain TEXT,
            plot_color TEXT,
            parmasto_length_mean REAL,
            parmasto_width_mean REAL,
            parmasto_q_mean REAL,
            parmasto_v_sp_length REAL,
            parmasto_v_sp_width REAL,
            parmasto_v_sp_q REAL,
            parmasto_v_ind_length REAL,
            parmasto_v_ind_width REAL,
            parmasto_v_ind_q REAL,
            length_min REAL,
            length_p05 REAL,
            length_p50 REAL,
            length_p95 REAL,
            length_max REAL,
            length_avg REAL,
            width_min REAL,
            width_p05 REAL,
            width_p50 REAL,
            width_p95 REAL,
            width_max REAL,
            width_avg REAL,
            q_min REAL,
            q_p05 REAL,
            q_p50 REAL,
            q_p95 REAL,
            q_max REAL,
            q_avg REAL,
            metadata_json TEXT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    conn.commit()
    conn.close()

    _ensure_reference_columns(ref_path)
    if seed_from_bundle:
        _copy_reference_seed_rows(bundled_path, ref_path)
    if migrate_legacy:
        _migrate_reference_values(ref_path)
    _migrate_reference_mounts_and_stains(ref_path)

    library_conn = sqlite3.connect(ref_path)
    try:
        init_reference_library_schema(library_conn)
    finally:
        library_conn.close()

def _ensure_reference_columns(ref_path: Path | None = None):
    """Ensure new percentile columns exist in the reference values table."""
    path = Path(ref_path) if ref_path is not None else get_reference_database_path()
    conn = sqlite3.connect(path)
    cursor = conn.cursor()
    cursor.execute("PRAGMA table_info(reference_values)")
    existing = {row[1] for row in cursor.fetchall()}
    to_add = {
        "stain": "TEXT",
        "plot_color": "TEXT",
        "parmasto_length_mean": "REAL",
        "parmasto_width_mean": "REAL",
        "parmasto_q_mean": "REAL",
        "parmasto_v_sp_length": "REAL",
        "parmasto_v_sp_width": "REAL",
        "parmasto_v_sp_q": "REAL",
        "parmasto_v_ind_length": "REAL",
        "parmasto_v_ind_width": "REAL",
        "parmasto_v_ind_q": "REAL",
        "length_p05": "REAL",
        "length_p50": "REAL",
        "length_p95": "REAL",
        "width_p05": "REAL",
        "width_p50": "REAL",
        "width_p95": "REAL",
        "q_p05": "REAL",
        "q_p50": "REAL",
        "q_p95": "REAL",
        "metadata_json": "TEXT",
    }
    for col, col_type in to_add.items():
        if col not in existing:
            cursor.execute(f"ALTER TABLE reference_values ADD COLUMN {col} {col_type}")
    conn.commit()
    conn.close()

def _migrate_reference_values(ref_path: Path | None = None):
    """Copy legacy reference values from the main database if needed."""
    path = Path(ref_path) if ref_path is not None else get_reference_database_path()
    ref_conn = sqlite3.connect(path)
    ref_cursor = ref_conn.cursor()
    ref_cursor.execute('SELECT COUNT(*) FROM reference_values')
    ref_count = ref_cursor.fetchone()[0]
    ref_conn.close()

    if ref_count:
        return

    main_conn = sqlite3.connect(get_database_path())
    main_cursor = main_conn.cursor()
    main_cursor.execute("""
        SELECT name FROM sqlite_master
        WHERE type = 'table' AND name = 'reference_values'
    """)
    if not main_cursor.fetchone():
        main_conn.close()
        return

    main_cursor.execute("PRAGMA table_info(reference_values)")
    main_cols = {row[1] for row in main_cursor.fetchall()}
    has_p05 = "length_p05" in main_cols
    has_p50 = "length_p50" in main_cols
    has_p95 = "length_p95" in main_cols
    has_wp05 = "width_p05" in main_cols
    has_wp50 = "width_p50" in main_cols
    has_wp95 = "width_p95" in main_cols
    has_qp50 = "q_p50" in main_cols
    has_stain = "stain" in main_cols
    has_plot_color = "plot_color" in main_cols
    has_parmasto_length_mean = "parmasto_length_mean" in main_cols
    has_parmasto_width_mean = "parmasto_width_mean" in main_cols
    has_parmasto_q_mean = "parmasto_q_mean" in main_cols
    has_parmasto_v_sp_length = "parmasto_v_sp_length" in main_cols
    has_parmasto_v_sp_width = "parmasto_v_sp_width" in main_cols
    has_parmasto_v_sp_q = "parmasto_v_sp_q" in main_cols
    has_parmasto_v_ind_length = "parmasto_v_ind_length" in main_cols
    has_parmasto_v_ind_width = "parmasto_v_ind_width" in main_cols
    has_parmasto_v_ind_q = "parmasto_v_ind_q" in main_cols

    if (
        has_p05 or has_p50 or has_p95 or has_wp05 or has_wp50 or has_wp95 or has_qp50
        or has_stain or has_plot_color
        or has_parmasto_length_mean or has_parmasto_width_mean or has_parmasto_q_mean
        or has_parmasto_v_sp_length or has_parmasto_v_sp_width or has_parmasto_v_sp_q
        or has_parmasto_v_ind_length or has_parmasto_v_ind_width or has_parmasto_v_ind_q
    ):
        main_cursor.execute('''
            SELECT genus, species, source, mount_medium,
                   {stain_expr},
                   {plot_color_expr},
                   {parmasto_length_mean_expr},
                   {parmasto_width_mean_expr},
                   {parmasto_q_mean_expr},
                   {parmasto_v_sp_length_expr},
                   {parmasto_v_sp_width_expr},
                   {parmasto_v_sp_q_expr},
                   {parmasto_v_ind_length_expr},
                   {parmasto_v_ind_width_expr},
                   {parmasto_v_ind_q_expr},
                   length_min, length_p05, length_p50, length_p95, length_max, length_avg,
                   width_min, width_p05, width_p50, width_p95, width_max, width_avg,
                   q_min, q_p50, q_max, q_avg, updated_at
            FROM reference_values
        '''.format(
            stain_expr="stain" if has_stain else "NULL",
            plot_color_expr="plot_color" if has_plot_color else "NULL",
            parmasto_length_mean_expr="parmasto_length_mean" if has_parmasto_length_mean else "NULL",
            parmasto_width_mean_expr="parmasto_width_mean" if has_parmasto_width_mean else "NULL",
            parmasto_q_mean_expr="parmasto_q_mean" if has_parmasto_q_mean else "NULL",
            parmasto_v_sp_length_expr="parmasto_v_sp_length" if has_parmasto_v_sp_length else "NULL",
            parmasto_v_sp_width_expr="parmasto_v_sp_width" if has_parmasto_v_sp_width else "NULL",
            parmasto_v_sp_q_expr="parmasto_v_sp_q" if has_parmasto_v_sp_q else "NULL",
            parmasto_v_ind_length_expr="parmasto_v_ind_length" if has_parmasto_v_ind_length else "NULL",
            parmasto_v_ind_width_expr="parmasto_v_ind_width" if has_parmasto_v_ind_width else "NULL",
            parmasto_v_ind_q_expr="parmasto_v_ind_q" if has_parmasto_v_ind_q else "NULL",
        ))
    else:
        main_cursor.execute('''
            SELECT genus, species, source, mount_medium, NULL, NULL,
                   NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                   length_min, NULL, NULL, NULL, length_max, length_avg,
                   width_min, NULL, NULL, NULL, width_max, width_avg,
                   q_min, NULL, q_max, q_avg, updated_at
            FROM reference_values
        ''')
    rows = main_cursor.fetchall()
    main_conn.close()

    if not rows:
        return

    ref_conn = sqlite3.connect(path)
    ref_cursor = ref_conn.cursor()
    ref_cursor.executemany('''
        INSERT INTO reference_values (
            genus, species, source, mount_medium, stain,
            plot_color,
            parmasto_length_mean, parmasto_width_mean, parmasto_q_mean,
            parmasto_v_sp_length, parmasto_v_sp_width, parmasto_v_sp_q,
            parmasto_v_ind_length, parmasto_v_ind_width, parmasto_v_ind_q,
            length_min, length_p05, length_p50, length_p95, length_max, length_avg,
            width_min, width_p05, width_p50, width_p95, width_max, width_avg,
            q_min, q_p50, q_max, q_avg, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ''', rows)
    ref_conn.commit()
    ref_conn.close()


def _migrate_reference_mounts_and_stains(ref_path: Path | None = None) -> None:
    """Move legacy stain-only mount values into the dedicated stain column."""
    path = Path(ref_path) if ref_path is not None else get_reference_database_path()
    conn = sqlite3.connect(path)
    cursor = conn.cursor()
    cursor.execute("SELECT id, mount_medium, stain FROM reference_values")
    for row_id, mount_medium, stain in cursor.fetchall():
        if str(stain or "").strip():
            canonical_stain = DatabaseTerms.canonicalize("stain", stain)
            if canonical_stain and canonical_stain != stain:
                cursor.execute(
                    "UPDATE reference_values SET stain = ? WHERE id = ?",
                    (canonical_stain, row_id),
                )
            continue
        canonical_stain = DatabaseTerms.canonicalize("stain", mount_medium)
        if canonical_stain in _DEFAULT_STAIN_TYPES[1:]:
            cursor.execute(
                "UPDATE reference_values SET stain = ?, mount_medium = NULL WHERE id = ?",
                (canonical_stain, row_id),
            )
    conn.commit()
    conn.close()


def _migrate_measure_categories_setting(cursor: sqlite3.Cursor) -> None:
    """Backfill built-in measure categories in existing settings rows."""
    def _canonicalize(value) -> str | None:
        if value is None:
            return None
        text = str(value).strip()
        if not text:
            return None
        normalized = re.sub(r"[\s_-]+", "", text.lower())
        mapping = {
            "manual": "Spores",
            "spore": "Spores",
            "spores": "Spores",
            "field": "Field",
            "basidia": "Basidia",
            "pileipellis": "Pileipellis",
            "pleurocystidia": "Pleurocystidia",
            "cheilocystidia": "Cheilocystidia",
            "caulocystidia": "Caulocystidia",
            "other": "Other",
        }
        return mapping.get(normalized, re.sub(r"\s+", "_", text))

    def _canonicalize_list(values: list) -> list[str]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for value in values or []:
            canonical = _canonicalize(value)
            if not canonical or canonical in seen:
                continue
            seen.add(canonical)
            cleaned.append(canonical)
        return cleaned

    key = "measure_categories"
    defaults = list(_DEFAULT_MEASURE_CATEGORIES)
    cursor.execute("SELECT value FROM settings WHERE key = ?", (key,))
    row = cursor.fetchone()

    if row is None or row[0] is None:
        normalized = list(defaults)
        cursor.execute(
            """
            INSERT INTO settings (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, json.dumps(normalized)),
        )
        return

    raw_value = row[0]
    try:
        parsed = json.loads(raw_value)
    except (TypeError, json.JSONDecodeError):
        parsed = []
    if not isinstance(parsed, list):
        parsed = []

    normalized = _canonicalize_list(parsed)
    merged = list(normalized) if normalized else list(defaults)
    if merged != parsed:
        cursor.execute(
            """
            INSERT INTO settings (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, json.dumps(merged)),
        )


def _migrate_contrast_options_setting(cursor: sqlite3.Cursor) -> None:
    """Backfill built-in contrast methods in existing settings rows."""

    def _canonicalize(value) -> str | None:
        if value is None:
            return None
        text = str(value).strip()
        if not text:
            return None
        normalized = re.sub(r"[\s_-]+", "", text.lower())
        mapping = {
            "notset": "Not_set",
            "bf": "BF",
            "brightfield": "BF",
            "df": "DF",
            "darkfield": "DF",
            "dic": "DIC",
            "differentialinterferencecontrast": "DIC",
            "oblique": "Oblique",
            "obliquelighting": "Oblique",
            "obliqueillumination": "Oblique",
            "phase": "Phase",
            "phasecontrast": "Phase",
            "hmc": "HMC",
            "hoffman": "HMC",
            "hoffmanmodulationcontrast": "HMC",
        }
        return mapping.get(normalized, re.sub(r"\s+", "_", text))

    def _canonicalize_list(values: list) -> list[str]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for value in values or []:
            canonical = _canonicalize(value)
            if not canonical or canonical in seen:
                continue
            seen.add(canonical)
            cleaned.append(canonical)
        return cleaned

    key = "contrast_options"
    defaults = list(_DEFAULT_CONTRAST_METHODS)
    cursor.execute("SELECT value FROM settings WHERE key = ?", (key,))
    row = cursor.fetchone()

    if row is None or row[0] is None:
        normalized = list(defaults)
        cursor.execute(
            """
            INSERT INTO settings (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, json.dumps(normalized)),
        )
        return

    raw_value = row[0]
    try:
        parsed = json.loads(raw_value)
    except (TypeError, json.JSONDecodeError):
        parsed = []
    if not isinstance(parsed, list):
        parsed = []

    normalized = _canonicalize_list(parsed)
    merged = list(normalized) if normalized else list(defaults)
    if merged != parsed:
        cursor.execute(
            """
            INSERT INTO settings (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, json.dumps(merged)),
        )


def _migrate_mount_and_stain_settings(cursor: sqlite3.Cursor) -> None:
    """Split stain values out of legacy mount settings and seed stain defaults."""

    def _load_list(key: str) -> list[str]:
        cursor.execute("SELECT value FROM settings WHERE key = ?", (key,))
        row = cursor.fetchone()
        if row is None or row[0] is None:
            return []
        try:
            parsed = json.loads(row[0])
        except (TypeError, json.JSONDecodeError):
            parsed = []
        return parsed if isinstance(parsed, list) else []

    def _save_value(key: str, value) -> None:
        cursor.execute(
            """
            INSERT INTO settings (key, value)
            VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, json.dumps(value) if isinstance(value, list) else value),
        )

    mount_values = _load_list("mount_options")
    stain_values = _load_list("stain_options")

    normalized_mounts = DatabaseTerms.canonicalize_list("mount", mount_values or _DEFAULT_MOUNT_MEDIA)
    normalized_stains = DatabaseTerms.canonicalize_list("stain", stain_values or _DEFAULT_STAIN_TYPES)

    moved_stains = []
    kept_mounts = []
    for value in normalized_mounts:
        canonical_stain = DatabaseTerms.canonicalize("stain", value)
        if canonical_stain in _DEFAULT_STAIN_TYPES[1:]:
            if canonical_stain not in moved_stains:
                moved_stains.append(canonical_stain)
        else:
            kept_mounts.append(value)

    merged_mounts = list(kept_mounts) if kept_mounts else list(_DEFAULT_MOUNT_MEDIA)

    merged_stains = list(normalized_stains)
    for value in moved_stains:
        if value not in merged_stains:
            merged_stains.append(value)
    if not merged_stains:
        merged_stains = list(_DEFAULT_STAIN_TYPES)

    _save_value("mount_options", merged_mounts)
    _save_value("stain_options", merged_stains)

    cursor.execute("SELECT value FROM settings WHERE key = ?", ("last_used_mount",))
    last_mount_row = cursor.fetchone()
    last_mount = last_mount_row[0] if last_mount_row else None
    canonical_stain = DatabaseTerms.canonicalize("stain", last_mount)
    if canonical_stain in _DEFAULT_STAIN_TYPES[1:]:
        _save_value("last_used_stain", canonical_stain)
        _save_value("last_used_mount", "Not_set")


def _migrate_images_mounts_and_stains(cursor: sqlite3.Cursor) -> None:
    """Move legacy stain-only image mount values into the dedicated stain column."""
    cursor.execute("SELECT id, mount_medium, stain FROM images")
    for row_id, mount_medium, stain in cursor.fetchall():
        if str(stain or "").strip():
            canonical_stain = DatabaseTerms.canonicalize("stain", stain)
            if canonical_stain and canonical_stain != stain:
                cursor.execute(
                    "UPDATE images SET stain = ? WHERE id = ?",
                    (canonical_stain, row_id),
                )
            continue
        canonical_stain = DatabaseTerms.canonicalize("stain", mount_medium)
        if canonical_stain in _DEFAULT_STAIN_TYPES[1:]:
            cursor.execute(
                "UPDATE images SET stain = ?, mount_medium = NULL WHERE id = ?",
                (canonical_stain, row_id),
            )


def _migrate_image_sort_order(cursor: sqlite3.Cursor) -> None:
    """Backfill and normalize per-observation image ordering."""
    cursor.execute("SELECT DISTINCT observation_id FROM images WHERE observation_id IS NOT NULL ORDER BY observation_id")
    observation_ids = [row[0] for row in cursor.fetchall() if row and row[0] is not None]
    for observation_id in observation_ids:
        cursor.execute(
            """
            SELECT id, sort_order, image_type, micro_category, created_at
            FROM images
            WHERE observation_id = ?
            ORDER BY
                CASE WHEN sort_order IS NULL THEN 1 ELSE 0 END,
                sort_order,
                image_type,
                micro_category,
                created_at,
                id
            """,
            (observation_id,),
        )
        rows = cursor.fetchall()
        for index, row in enumerate(rows):
            image_id = row[0]
            current_sort_order = row[1]
            if current_sort_order == index:
                continue
            cursor.execute(
                "UPDATE images SET sort_order = ? WHERE id = ?",
                (index, image_id),
            )


def ensure_image_provenance_columns(cursor: sqlite3.Cursor) -> None:
    """Ensure local-only image provenance columns exist."""
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='images'")
    if not cursor.fetchone():
        return

    cursor.execute("PRAGMA table_info(images)")
    columns = {str(row[1] or "") for row in cursor.fetchall()}
    for column_name in ("source_role", "file_purpose", "original_mime_type", "working_mime_type"):
        if column_name in columns:
            continue
        cursor.execute(f"ALTER TABLE images ADD COLUMN {column_name} TEXT")


def ensure_calibration_uuid_column(cursor: sqlite3.Cursor) -> None:
    """Ensure calibrations have a stable local UUID identity."""
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='calibrations'")
    if not cursor.fetchone():
        return

    cursor.execute("PRAGMA table_info(calibrations)")
    columns = {row[1] for row in cursor.fetchall()}
    if "calibration_uuid" not in columns:
        cursor.execute("ALTER TABLE calibrations ADD COLUMN calibration_uuid TEXT")

    cursor.execute("SELECT id, calibration_uuid FROM calibrations ORDER BY id")
    rows = cursor.fetchall()
    seen: set[str] = set()
    updates: list[tuple[str, int]] = []

    def _new_uuid() -> str:
        while True:
            candidate = str(uuid.uuid4())
            if candidate not in seen:
                return candidate

    for calibration_id, calibration_uuid in rows:
        raw_value = str(calibration_uuid).strip() if calibration_uuid is not None else ""
        if not raw_value:
            normalized = _new_uuid()
        else:
            try:
                normalized = str(uuid.UUID(raw_value))
            except (TypeError, ValueError, AttributeError):
                normalized = _new_uuid()

        if normalized in seen:
            normalized = _new_uuid()
        seen.add(normalized)
        if normalized != calibration_uuid:
            updates.append((normalized, calibration_id))

    if updates:
        cursor.executemany(
            "UPDATE calibrations SET calibration_uuid = ? WHERE id = ?",
            updates,
        )

    cursor.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_calibrations_uuid
        ON calibrations(calibration_uuid)
        WHERE calibration_uuid IS NOT NULL AND TRIM(calibration_uuid) != ''
        """
    )


SYNC_KEY_TABLES = ("observations", "images", "spore_measurements")


def new_sync_key() -> str:
    """Return a fresh immutable local record sync key (uuid4)."""
    return str(uuid.uuid4())


def ensure_sync_key_columns(cursor: sqlite3.Cursor) -> None:
    """Ensure the immutable local record sync key exists on synced tables.

    Rows without a cloud link get a fresh uuid4 key. Rows already linked to
    the cloud keep NULL: they mirror the cloud row's key, so no device claims
    a key for a record that already exists in the cloud. Idempotent.
    """
    for table in SYNC_KEY_TABLES:
        cursor.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)
        )
        if not cursor.fetchone():
            continue
        cursor.execute(f"PRAGMA table_info({table})")
        columns = {str(row[1] or "") for row in cursor.fetchall()}
        if "sync_key" not in columns:
            cursor.execute(f"ALTER TABLE {table} ADD COLUMN sync_key TEXT")
        unlinked = (
            "(cloud_id IS NULL OR TRIM(cloud_id) = '')" if "cloud_id" in columns else "1"
        )
        cursor.execute(
            f"SELECT id FROM {table} WHERE sync_key IS NULL AND {unlinked} ORDER BY id"
        )
        updates = [(new_sync_key(), row[0]) for row in cursor.fetchall()]
        if updates:
            cursor.executemany(f"UPDATE {table} SET sync_key = ? WHERE id = ?", updates)
        cursor.execute(
            f"CREATE UNIQUE INDEX IF NOT EXISTS idx_{table}_sync_key "
            f"ON {table}(sync_key) WHERE sync_key IS NOT NULL"
        )


LEGACY_RECOVERY_MARKER_COLUMN = "legacy_recovery_pending"


def ensure_legacy_recovery_marker_columns(cursor: sqlite3.Cursor) -> None:
    """Add the one-time legacy-recovery marker to the synced tables.

    When the column is first added, every row without a ``cloud_id`` is
    marked: it existed before the upgrade and was never confirmed in the
    cloud, so an older desktop may have created its cloud row and crashed
    before storing the id. The marker is never set again afterwards; rows
    created later get the default 0. Idempotent.
    """
    for table in SYNC_KEY_TABLES:
        cursor.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)
        )
        if not cursor.fetchone():
            continue
        cursor.execute(f"PRAGMA table_info({table})")
        columns = {str(row[1] or "") for row in cursor.fetchall()}
        if LEGACY_RECOVERY_MARKER_COLUMN in columns:
            continue
        cursor.execute(
            f"ALTER TABLE {table} ADD COLUMN {LEGACY_RECOVERY_MARKER_COLUMN} "
            "INTEGER NOT NULL DEFAULT 0"
        )
        unlinked = (
            "(cloud_id IS NULL OR TRIM(cloud_id) = '')" if "cloud_id" in columns else "1"
        )
        cursor.execute(
            f"UPDATE {table} SET {LEGACY_RECOVERY_MARKER_COLUMN} = 1 WHERE {unlinked}"
        )


def ensure_calibration_assets_table(cursor: sqlite3.Cursor) -> None:
    """Ensure the local calibration assets table exists."""
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='calibration_assets'")
    if cursor.fetchone():
        return

    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS calibration_assets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset_uuid TEXT NOT NULL,
            calibration_id INTEGER,
            calibration_uuid TEXT,
            role TEXT NOT NULL,
            source_role TEXT,
            file_purpose TEXT,
            local_path TEXT,
            original_path TEXT,
            cloud_storage_path TEXT,
            mime_type TEXT,
            width INTEGER,
            height INTEGER,
            bytes INTEGER,
            sha256 TEXT,
            metadata_json TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (calibration_id) REFERENCES calibrations(id) ON DELETE CASCADE
        )
        """
    )
    cursor.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_calibration_assets_uuid ON calibration_assets(asset_uuid)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_calibration_assets_calibration_id ON calibration_assets(calibration_id)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_calibration_assets_calibration_uuid ON calibration_assets(calibration_uuid)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_calibration_assets_role ON calibration_assets(role)"
    )


def _ensure_image_tombstones_table(cursor: sqlite3.Cursor) -> None:
    """Ensure the local image tombstones table exists."""
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS image_tombstones (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            deleted_cloud_id TEXT NOT NULL,
            deleted_at TEXT NOT NULL,
            delete_synced_at TEXT,
            deleted_storage_path TEXT,
            deleted_observation_cloud_id TEXT,
            local_observation_id INTEGER,
            local_image_id INTEGER,
            image_type TEXT,
            filepath TEXT,
            original_filepath TEXT,
            intent TEXT NOT NULL DEFAULT 'unknown' CHECK (intent IN ('local', 'observed', 'unknown'))
        )
        """
    )
    cursor.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_image_tombstones_deleted_cloud_id "
        "ON image_tombstones(deleted_cloud_id)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_image_tombstones_delete_synced_at "
        "ON image_tombstones(delete_synced_at)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_image_tombstones_deleted_observation_cloud_id "
        "ON image_tombstones(deleted_observation_cloud_id)"
    )


def _repair_remote_tombstones_hiding_active_images(cursor: sqlite3.Cursor) -> int:
    """Detach remote tombstones that were incorrectly tied to active images.

    A completed local image deletion removes the image row in the same
    transaction that creates its tombstone.  A tombstone whose
    ``local_image_id`` still resolves to an active image therefore came from
    the former remote-tombstone reconciliation bug, not a local deletion.
    """
    cursor.execute(
        """
        UPDATE image_tombstones
        SET local_image_id = NULL
        WHERE local_image_id IS NOT NULL
          AND EXISTS (
              SELECT 1
              FROM images AS i
              WHERE i.id = image_tombstones.local_image_id
          )
        """
    )
    return max(int(cursor.rowcount or 0), 0)


def ensure_portable_import_schema(connection: sqlite3.Connection) -> None:
    """Create the local-only portable import identity schema."""
    observation_columns = {
        str(row[1])
        for row in connection.execute("PRAGMA table_info(observations)")
    }
    if "portable_cloud_identity_pending" not in observation_columns:
        connection.execute(
            "ALTER TABLE observations ADD COLUMN portable_cloud_identity_pending "
            "INTEGER NOT NULL DEFAULT 0"
        )
    connection.execute('''
        CREATE TABLE IF NOT EXISTS portable_import_provenance (
            archive_id TEXT NOT NULL,
            source_item_type TEXT NOT NULL,
            source_item_id TEXT NOT NULL,
            destination_item_id TEXT NOT NULL,
            source_content_sha256 TEXT NOT NULL,
            imported_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (archive_id, source_item_type, source_item_id),
            CHECK (length(trim(archive_id)) > 0),
            CHECK (length(trim(source_item_type)) > 0),
            CHECK (length(trim(source_item_id)) > 0),
            CHECK (length(trim(destination_item_id)) > 0),
            CHECK (length(source_content_sha256) = 64),
            CHECK (source_content_sha256 NOT GLOB '*[^0-9a-f]*'),
            CHECK (source_item_type IN (
                'observation', 'image', 'measurement', 'annotation',
                'session_log', 'session', 'calibration', 'calibration_asset',
                'reference_use', 'reference_value', 'reference_work',
                'reference_treatment', 'reference_measurement_set', 'archive'
            ))
        )
    ''')
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_portable_import_provenance_destination "
        "ON portable_import_provenance (source_item_type, destination_item_id)"
    )


def init_database(
    db_path: Path | None = None,
    reference_path: Path | None = None,
    *,
    run_model_backfills: bool = True,
):
    """Initialize or migrate the requested database paths with production schema helpers."""
    if db_path is not None and reference_path is None:
        raise ValueError("reference_path is required when db_path is explicit")
    if reference_path is not None and db_path is None:
        raise ValueError("db_path is required when reference_path is explicit")
    db_path = Path(db_path) if db_path is not None else get_database_path()
    db_path.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    # Observations table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date TEXT NOT NULL,
            location TEXT,
            habitat TEXT,
            genus TEXT,
            species TEXT,
            artsdata_id INTEGER,
            artportalen_id INTEGER,
            publish_target TEXT DEFAULT 'artsobs_no',
            is_draft INTEGER DEFAULT 1,
            sharing_scope TEXT DEFAULT 'public',
            location_public INTEGER DEFAULT 1,
            location_precision TEXT DEFAULT 'exact',
            common_name TEXT,
            species_guess TEXT,
            uncertain INTEGER DEFAULT 0,
            unspontaneous INTEGER DEFAULT 0,
            determination_method INTEGER,
            notes TEXT,
            inaturalist_id INTEGER,
            inaturalist_taxon_id INTEGER,
            mushroomobserver_id INTEGER,
            red_list_category TEXT,
            red_list_categories_json TEXT,
            folder_path TEXT,
            spore_statistics TEXT,
            auto_threshold REAL,
            author TEXT,
            source_type TEXT DEFAULT 'personal',
            citation TEXT,
            data_provider TEXT,
            habitat_nin2_path TEXT,
            habitat_substrate_path TEXT,
            habitat_host_genus TEXT,
            habitat_host_species TEXT,
            habitat_host_common_name TEXT,
            habitat_nin2_note TEXT,
            habitat_substrate_note TEXT,
            habitat_grows_on_note TEXT,
            open_comment TEXT,
            private_comment TEXT,
            interesting_comment INTEGER DEFAULT 0,
            country_code TEXT,
            region_id TEXT,
            location_source TEXT,
            location_status TEXT,
            ai_state_json TEXT,
            ai_selected_service TEXT,
            ai_selected_taxon_id TEXT,
            ai_selected_scientific_name TEXT,
            ai_selected_probability REAL,
            ai_selected_at TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # Add spore_statistics column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN spore_statistics TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add auto_threshold column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN auto_threshold REAL')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add author column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN author TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add artsdata_id column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN artsdata_id INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add Mushroom Observer ID column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN mushroomobserver_id INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add Artportalen ID column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN artportalen_id INTEGER')
    except sqlite3.OperationalError:
        pass

    # Add publish target column if it doesn't exist
    try:
        cursor.execute("ALTER TABLE observations ADD COLUMN publish_target TEXT DEFAULT 'artsobs_no'")
    except sqlite3.OperationalError:
        pass

    # Remove legacy adb_taxon_id column if present.
    try:
        cursor.execute('ALTER TABLE observations DROP COLUMN adb_taxon_id')
    except sqlite3.OperationalError:
        pass

    # Add source tracking columns if they don't exist
    try:
        cursor.execute("ALTER TABLE observations ADD COLUMN source_type TEXT DEFAULT 'personal'")
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN citation TEXT')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN data_provider TEXT')
    except sqlite3.OperationalError:
        pass

    # Settings table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )
    ''')
    _migrate_contrast_options_setting(cursor)
    _migrate_mount_and_stain_settings(cursor)
    _migrate_measure_categories_setting(cursor)

    # Add genus column if it doesn't exist (migration for existing DBs)
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN genus TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add species column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN species TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add common_name column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN common_name TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add uncertain column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN uncertain INTEGER DEFAULT 0')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add unspontaneous column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN unspontaneous INTEGER DEFAULT 0')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add determination_method column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN determination_method INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add folder_path column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN folder_path TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add GPS latitude column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN gps_latitude REAL')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add GPS longitude column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN gps_longitude REAL')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add structured habitat columns if they don't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_nin2_path TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_substrate_path TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_host_genus TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_host_species TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_host_common_name TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_nin2_note TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_substrate_note TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN habitat_grows_on_note TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN open_comment TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN private_comment TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN interesting_comment INTEGER DEFAULT 0')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN ai_state_json TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN ai_selected_service TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN ai_selected_taxon_id TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN ai_selected_scientific_name TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN ai_selected_probability REAL')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN ai_selected_at TIMESTAMP')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        # Stage 3B.2 taxonomy-v2 identity column. NULLable, additive; the
        # backfill script populates it via database/migrate_observations_sporely_id.py.
        cursor.execute('ALTER TABLE observations ADD COLUMN sporely_taxon_id INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists
    # Taxonomy-v2 closeout Stage 2: provenance for the identity above. The
    # bare integer cannot say whether it came from a compiled taxonomy-v2
    # artifact, from an authoritative resolution of a namespaced external
    # identifier, or from a legacy namespace-lost integer — and only the first
    # two license asserting a Sporely-owned ID. These columns carry the
    # ``(source_system, namespace, external_id)`` tuple an unresolved external
    # selection must keep, so provenance survives an app restart. All
    # NULLable and additive; see utils/taxon_identity.py for the state machine.
    for _identity_column, _identity_type in (
        ('taxon_identity_state', 'TEXT'),
        ('taxon_identity_proof', 'TEXT'),
        ('taxon_identity_source_system', 'TEXT'),
        ('taxon_identity_namespace', 'TEXT'),
        ('taxon_identity_external_id', 'TEXT'),
        # The verbatim provider string ("NBIC:53482"). identity-contract.md
        # requires the raw value to be retained; the stripped numeric
        # component alone is meaningful only under a declared namespace bridge.
        ('taxon_identity_raw_external_id', 'TEXT'),
        # Release/response provenance for the identity: which taxonomy release
        # or provider response the binding was established against. The stage
        # requires preserving it "if available", and a value that lives only in
        # memory does not survive the app restart the stage asks us to audit.
        ('taxon_identity_provenance', 'TEXT'),
    ):
        try:
            cursor.execute(
                f'ALTER TABLE observations ADD COLUMN {_identity_column} {_identity_type}'
            )
        except sqlite3.OperationalError:
            pass  # Column already exists
    try:
        # Stage 3B.3: exact scientific-name string the observer selected
        # (e.g. "Hygrocybe conica var. pseudoconica"). Verbatim, no
        # reformatting. NULL when the observer never made an explicit
        # taxonomy-suggestion selection.
        cursor.execute(
            'ALTER TABLE observations ADD COLUMN scientific_name_snapshot TEXT'
        )
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        # Stage 3B.3: rank of the selection above. Whitelisted at write time
        # to NULL or one of {genus, species, subspecies, variety, form,
        # aggregate}. Enforced in Python; no CHECK constraint so legacy
        # databases upgrade cleanly.
        cursor.execute(
            'ALTER TABLE observations ADD COLUMN taxon_rank_snapshot TEXT'
        )
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN inaturalist_id INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN inaturalist_taxon_id INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN red_list_category TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN red_list_categories_json TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add reverse-geocoded ISO 3166-1 alpha-2 country column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN country_code TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add cloud region id column (preserved from cloud data; desktop never invents it)
    try:
        cursor.execute('ALTER TABLE observations ADD COLUMN region_id TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Private location provenance mirrored from the cloud (sporely-web
    # migration 20261012105630). Stored as received; NULL means unattributed.
    for column in ('location_source', 'location_status'):
        try:
            cursor.execute(f'ALTER TABLE observations ADD COLUMN {column} TEXT')
        except sqlite3.OperationalError:
            pass  # Column already exists

    # Images table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS images (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            observation_id INTEGER,
            filepath TEXT NOT NULL,
            original_filepath TEXT,
            captured_at TIMESTAMP,
            sort_order INTEGER,
            image_type TEXT CHECK(image_type IN ('field', 'microscope')),
            micro_category TEXT,
            objective_name TEXT,
            scale_microns_per_pixel REAL,
            resample_scale_factor REAL,
            mount_medium TEXT,
            stain TEXT,
            sample_type TEXT,
            sample_source TEXT,
            contrast TEXT,
            measure_color TEXT,
            notes TEXT,
            lab_metadata TEXT,
            ai_crop_x1 REAL,
            ai_crop_y1 REAL,
            ai_crop_x2 REAL,
            ai_crop_y2 REAL,
            ai_crop_source_w INTEGER,
            ai_crop_source_h INTEGER,
            ai_crop_is_custom INTEGER DEFAULT 0,
            crop_mode TEXT,
            gps_source INTEGER DEFAULT 0,
            ingest_method TEXT,
            artsobs_web_unpublished INTEGER DEFAULT 0,
            scale_bar_x1 REAL,
            scale_bar_y1 REAL,
            scale_bar_x2 REAL,
            scale_bar_y2 REAL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            source_role TEXT,
            file_purpose TEXT,
            original_mime_type TEXT,
            working_mime_type TEXT,
            FOREIGN KEY (observation_id) REFERENCES observations(id)
        )
    ''')

    # Add micro_category column if it doesn't exist (migration for existing DBs)
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN micro_category TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add objective_name column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN objective_name TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add original_filepath column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN original_filepath TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    try:
        cursor.execute('ALTER TABLE images ADD COLUMN captured_at TIMESTAMP')
    except sqlite3.OperationalError:
        pass  # Column already exists

    try:
        cursor.execute('ALTER TABLE images ADD COLUMN sort_order INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add mount_medium column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN mount_medium TEXT')
    except sqlite3.OperationalError:
        pass

    # Add stain column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN stain TEXT')
    except sqlite3.OperationalError:
        pass

    # Add sample_type column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN sample_type TEXT')
    except sqlite3.OperationalError:
        pass

    # Add sample_source column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN sample_source TEXT')
    except sqlite3.OperationalError:
        pass

    # Migrate legacy sample_type='Spore_print' rows: move to sample_source, clear sample_type.
    # Sample_type historically conflated specimen condition and material source; Spore_print
    # is a source, not a condition. Only touch rows where sample_source is still empty so we
    # never overwrite an explicit user value.
    try:
        cursor.execute(
            """
            UPDATE images
               SET sample_source = 'Spore_print',
                   sample_type = NULL
             WHERE lower(coalesce(sample_type, '')) IN ('spore_print', 'sporeprint', 'spore print')
               AND (sample_source IS NULL OR sample_source = '')
            """
        )
    except sqlite3.OperationalError:
        pass

    # Add contrast column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN contrast TEXT')
    except sqlite3.OperationalError:
        pass

    # Add measure_color column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN measure_color TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add structured lab metadata snapshot if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN lab_metadata TEXT')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add resample_scale_factor column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN resample_scale_factor REAL')
    except sqlite3.OperationalError:
        pass  # Column already exists

    _migrate_images_mounts_and_stains(cursor)
    _migrate_image_sort_order(cursor)

    # Add calibration_id column to link images to calibrations
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN calibration_id INTEGER')
    except sqlite3.OperationalError:
        pass  # Column already exists

    # Add AI crop columns for Artsorakelet
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ai_crop_x1 REAL')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ai_crop_y1 REAL')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ai_crop_x2 REAL')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ai_crop_y2 REAL')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ai_crop_source_w INTEGER')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ai_crop_source_h INTEGER')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ai_crop_is_custom INTEGER DEFAULT 0')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN crop_mode TEXT')
    except sqlite3.OperationalError:
        pass

    # Add GPS source flag for observation metadata
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN gps_source INTEGER DEFAULT 0')
    except sqlite3.OperationalError:
        pass

    # Cloud-only ingestion provenance (how a photo entered Sporely). Stored as
    # received from the cloud; desktop-created images keep NULL.
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN ingest_method TEXT')
    except sqlite3.OperationalError:
        pass

    # Add pending Artsobs web upload flag for images
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN artsobs_web_unpublished INTEGER DEFAULT 0')
    except sqlite3.OperationalError:
        pass

    # Add stored scale bar endpoints for Prepare Images overlay restore
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN scale_bar_x1 REAL')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN scale_bar_y1 REAL')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN scale_bar_x2 REAL')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE images ADD COLUMN scale_bar_y2 REAL')
    except sqlite3.OperationalError:
        pass

    ensure_image_provenance_columns(cursor)

    # Session logs for Live Lab / retrospective ingestion workflows
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS session_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            observation_id INTEGER NOT NULL,
            session_id TEXT NOT NULL,
            session_kind TEXT NOT NULL DEFAULT 'live',
            event_type TEXT NOT NULL,
            attribute_name TEXT,
            value TEXT,
            metadata_json TEXT,
            recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (observation_id) REFERENCES observations(id)
        )
    ''')

    try:
        cursor.execute('ALTER TABLE session_logs ADD COLUMN session_id TEXT')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute("ALTER TABLE session_logs ADD COLUMN session_kind TEXT NOT NULL DEFAULT 'live'")
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE session_logs ADD COLUMN event_type TEXT')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE session_logs ADD COLUMN attribute_name TEXT')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE session_logs ADD COLUMN value TEXT')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE session_logs ADD COLUMN metadata_json TEXT')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE session_logs ADD COLUMN recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE session_logs ADD COLUMN created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP')
    except sqlite3.OperationalError:
        pass

    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_session_logs_observation_recorded "
        "ON session_logs (observation_id, recorded_at DESC, id DESC)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_session_logs_session_recorded "
        "ON session_logs (session_id, recorded_at DESC, id DESC)"
    )

    # Local-only replay identity for portable archives. These mappings are
    # deliberately separate from every cloud identity column.
    ensure_portable_import_schema(conn)

    # Spore measurements table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS spore_measurements (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            image_id INTEGER NOT NULL,
            length_um REAL NOT NULL,
            width_um REAL,
            measurement_type TEXT DEFAULT 'manual',
            gallery_rotation INTEGER DEFAULT 0,
            p1_x REAL,
            p1_y REAL,
            p2_x REAL,
            p2_y REAL,
            p3_x REAL,
            p3_y REAL,
            p4_x REAL,
            p4_y REAL,
            notes TEXT,
            measured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (image_id) REFERENCES images(id)
        )
    ''')

    # Add gallery_rotation column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE spore_measurements ADD COLUMN gallery_rotation INTEGER DEFAULT 0')
    except sqlite3.OperationalError:
        pass

    # Add cloud_id for Supabase sync tracking
    try:
        cursor.execute('ALTER TABLE spore_measurements ADD COLUMN cloud_id TEXT')
    except sqlite3.OperationalError:
        pass

    # Thumbnails for efficient loading and ML training
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS thumbnails (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            image_id INTEGER NOT NULL,
            size_preset TEXT NOT NULL,
            filepath TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (image_id) REFERENCES images(id),
            UNIQUE(image_id, size_preset)
        )
    ''')

    # Spore annotations for ML training (bounding boxes + measurements)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS spore_annotations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            image_id INTEGER NOT NULL,
            measurement_id INTEGER,
            spore_number INTEGER,
            bbox_x INTEGER,
            bbox_y INTEGER,
            bbox_width INTEGER,
            bbox_height INTEGER,
            center_x REAL,
            center_y REAL,
            length_um REAL,
            width_um REAL,
            rotation_angle REAL,
            annotation_source TEXT DEFAULT 'manual',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (image_id) REFERENCES images(id),
            FOREIGN KEY (measurement_id) REFERENCES spore_measurements(id)
        )
    ''')

    _ensure_image_tombstones_table(cursor)
    repaired_remote_tombstones = _repair_remote_tombstones_hiding_active_images(cursor)
    if repaired_remote_tombstones:
        print(
            "[cloud_sync] Repaired "
            f"{repaired_remote_tombstones} remote tombstones that incorrectly hid active local images"
        )

    # Calibrations table for storing objective calibration history
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS calibrations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            calibration_uuid TEXT NOT NULL,
            objective_key TEXT NOT NULL,
            calibration_date TEXT NOT NULL,
            calibration_image_date TEXT,
            microns_per_pixel REAL NOT NULL,
            microns_per_pixel_std REAL,
            confidence_interval_low REAL,
            confidence_interval_high REAL,
            num_measurements INTEGER,
            measurements_json TEXT,
            image_filepath TEXT,
            camera TEXT,
            megapixels REAL,
            target_sampling_pct REAL,
            resample_scale_factor REAL,
            calibration_image_width INTEGER,
            calibration_image_height INTEGER,
            notes TEXT,
            is_active INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # Add camera column if it doesn't exist (migration for existing DBs)
    try:
        cursor.execute('ALTER TABLE calibrations ADD COLUMN camera TEXT')
    except sqlite3.OperationalError:
        pass
    # Add megapixels column if it doesn't exist (migration for existing DBs)
    try:
        cursor.execute('ALTER TABLE calibrations ADD COLUMN megapixels REAL')
    except sqlite3.OperationalError:
        pass
    # Add target sampling percent column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE calibrations ADD COLUMN target_sampling_pct REAL')
    except sqlite3.OperationalError:
        pass
    # Add resample scale factor column if it doesn't exist
    try:
        cursor.execute('ALTER TABLE calibrations ADD COLUMN resample_scale_factor REAL')
    except sqlite3.OperationalError:
        pass
    # Add calibration image dimensions if they don't exist
    try:
        cursor.execute('ALTER TABLE calibrations ADD COLUMN calibration_image_width INTEGER')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE calibrations ADD COLUMN calibration_image_height INTEGER')
    except sqlite3.OperationalError:
        pass
    try:
        cursor.execute('ALTER TABLE calibrations ADD COLUMN calibration_image_date TEXT')
    except sqlite3.OperationalError:
        pass

    ensure_calibration_uuid_column(cursor)
    ensure_calibration_assets_table(cursor)
    init_observation_reference_uses_schema(conn)

    cursor.execute('CREATE INDEX IF NOT EXISTS idx_observations_species ON observations(genus, species)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_observations_source ON observations(source_type)')

    # Cloud sync columns
    for stmt in (
        "ALTER TABLE observations ADD COLUMN cloud_id TEXT",
        "ALTER TABLE observations ADD COLUMN sync_status TEXT DEFAULT 'local'",
        "ALTER TABLE observations ADD COLUMN synced_at TIMESTAMP",
        "ALTER TABLE observations ADD COLUMN sync_error_code TEXT",
        "ALTER TABLE observations ADD COLUMN sync_error_message TEXT",
        "ALTER TABLE observations ADD COLUMN sync_blocked_reason TEXT",
        "ALTER TABLE observations ADD COLUMN sync_blocked_at TIMESTAMP",
        "ALTER TABLE observations ADD COLUMN is_draft INTEGER DEFAULT 1",
        "ALTER TABLE observations ADD COLUMN sharing_scope TEXT DEFAULT 'public'",
        "ALTER TABLE observations ADD COLUMN location_public INTEGER DEFAULT 1",
        "ALTER TABLE observations ADD COLUMN location_precision TEXT DEFAULT 'exact'",
        "ALTER TABLE observations ADD COLUMN spore_data_visibility TEXT DEFAULT 'public'",
        # Local-only cache of the last sync's public spore-mosaic input signature
        # (SHA-1 over eligible measurements + source-file fingerprints + pipeline
        # version). Never synced to cloud. Cleared when local mosaic inputs
        # change (see _clear_local_mosaic_signature). NULL means "no cached
        # signature yet"; treated as "always rebuild".
        "ALTER TABLE observations ADD COLUMN mosaic_signature TEXT",
        "ALTER TABLE images ADD COLUMN cloud_id TEXT",
        "ALTER TABLE images ADD COLUMN synced_at TIMESTAMP",
    ):
        try:
            cursor.execute(stmt)
        except sqlite3.OperationalError:
            pass  # Column already exists

    try:
        # SQLite cannot reliably add a column with a non-constant default during ALTER TABLE,
        # so add the column first and backfill it separately.
        cursor.execute("ALTER TABLE observations ADD COLUMN updated_at TIMESTAMP")
    except sqlite3.OperationalError:
        pass

    cursor.execute('CREATE INDEX IF NOT EXISTS idx_observations_cloud_id ON observations(cloud_id)')
    cursor.execute('CREATE INDEX IF NOT EXISTS idx_observations_sync_status ON observations(sync_status)')
    # The normalized-reference parent-delete trigger needs observations.cloud_id,
    # which is added above for legacy databases. Re-running the idempotent helper
    # installs that trigger after the column exists.
    init_observation_reference_uses_schema(conn)
    try:
        cursor.execute(
            "UPDATE observations SET updated_at = COALESCE(updated_at, created_at, CURRENT_TIMESTAMP) WHERE updated_at IS NULL"
        )
    except sqlite3.OperationalError:
        pass

    # Runs after every cloud_id column exists so linked rows keep NULL keys.
    ensure_sync_key_columns(cursor)
    ensure_legacy_recovery_marker_columns(cursor)
    # Sync-integrity B2: the local sync state, with its one-time migration
    # of the settings snapshots and the legacy dirty rows.
    from .observation_sync_state import ensure_observation_sync_state_schema

    sync_state_counts = ensure_observation_sync_state_schema(cursor)
    # A staged file install a crash interrupted is finished under its check,
    # or dropped with both files kept (V2).
    from .observation_sync_state import finish_pending_file_installs

    sync_state_counts["file_installs_finished"] = finish_pending_file_installs(cursor)

    conn.commit()
    # The migrations' report (desktop sync redesign §10.4): once, after commit.
    moved = {key: value for key, value in (sync_state_counts or {}).items() if value}
    if moved:
        print(f"[sync_state] local sync state migrated: {moved}", flush=True)
    conn.close()

    if run_model_backfills:
        try:
            from .models import CalibrationAssetDB

            CalibrationAssetDB.backfill_all()
        except Exception as exc:
            print(f"Warning: Could not backfill calibration assets: {exc}")

    init_reference_database(
        reference_path,
        seed_from_bundle=reference_path is None,
        migrate_legacy=reference_path is None,
    )
    print(f"Database initialized at {db_path}")

if __name__ == "__main__":
    init_database()
