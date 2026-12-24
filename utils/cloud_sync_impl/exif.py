"""Observation EXIF injection into pulled field images: a per-row patch of
the downloaded file before it is installed (redesign §11.4 R2b; the
database-wide backfill of already-downloaded files is gone).

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S6 of the cloud-sync extraction.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from database.models import ObservationDB, SettingsDB
from database.schema import get_connection


def _inject_obs_exif_into_field_image(
    image_path: Path,
    obs_lat: float | None,
    obs_lon: float | None,
    obs_altitude: float | None,
    obs_datetime_str: str | None,
    camera_model: str | None = None,
    iso: int | None = None,
    exposure_time: float | None = None,
    f_number: float | None = None,
    gps_accuracy: float | None = None,
) -> None:
    """Write observation GPS/datetime and camera metadata into an image that has no EXIF.

    Called on cloud-synced field images whose EXIF was stripped by the web
    app's conversion.  Only modifies the file when the image has no
    existing DateTimeOriginal AND the observation has GPS or datetime data.
    Does nothing for unsupported files or on any error.
    """
    if not image_path.exists():
        return
    suffix = image_path.suffix.lower()
    if suffix not in {'.jpg', '.jpeg', '.webp'}:
        return
    has_coords = obs_lat is not None and obs_lon is not None
    has_datetime = bool(obs_datetime_str)
    has_camera_data = any(x is not None for x in (camera_model, iso, exposure_time, f_number))
    if not has_coords and not has_datetime and not has_camera_data:
        return
    try:
        from PIL import Image as _PilImage, ExifTags as _ExifTags
        with _PilImage.open(image_path) as img:
            existing_exif = img.getexif()
            existing_tags = {
                _ExifTags.TAGS.get(k, k): v for k, v in existing_exif.items()
            } if existing_exif else {}
            already_has_dt = any(
                t in existing_tags
                for t in ('DateTimeOriginal', 'DateTimeDigitized', 'DateTime')
            )
            try:
                already_has_gps = bool(existing_exif.get_ifd(0x8825))
            except Exception:
                already_has_gps = False
                
            already_has_camera = any(
                t in existing_tags
                for t in ('Model', 'Make', 'ISOSpeedRatings', 'ExposureTime', 'FNumber')
            )
            
            if already_has_dt and already_has_gps and already_has_camera:
                return  # nothing to do

            exif = existing_exif if existing_exif is not None else img.getexif()

            if not already_has_dt and has_datetime:
                try:
                    dt_exif = _exif_datetime_from_text(obs_datetime_str)
                    # Tag 306 = DateTime, 36867 = DateTimeOriginal, 36868 = DateTimeDigitized
                    if dt_exif:
                        exif[306] = dt_exif
                        exif[36867] = dt_exif
                        exif[36868] = dt_exif
                except Exception:
                    pass

            if not already_has_gps and has_coords:
                try:
                    def _deg_to_rational(deg_float):
                        d = int(abs(deg_float))
                        m_float = (abs(deg_float) - d) * 60
                        m = int(m_float)
                        s_float = (m_float - m) * 60
                        s_num = int(round(s_float * 1000))
                        return ((d, 1), (m, 1), (s_num, 1000))

                    gps_ifd = {
                        1: 'N' if obs_lat >= 0 else 'S',    # GPSLatitudeRef
                        2: _deg_to_rational(obs_lat),        # GPSLatitude
                        3: 'E' if obs_lon >= 0 else 'W',    # GPSLongitudeRef
                        4: _deg_to_rational(obs_lon),        # GPSLongitude
                    }
                    if obs_altitude is not None:
                        altitude = float(obs_altitude)
                        gps_ifd[5] = 1 if altitude < 0 else 0  # GPSAltitudeRef
                        gps_ifd[6] = (int(round(abs(altitude) * 100)), 100)
                    if gps_accuracy is not None:
                        acc = float(gps_accuracy)
                        if acc >= 0:
                            gps_ifd[31] = (int(round(acc * 100)), 100)  # GPSHPositioningError
                    exif[34853] = gps_ifd  # GPSInfo
                except Exception:
                    pass
                    
            if not already_has_camera:
                try:
                    if camera_model:
                        exif[272] = camera_model  # Model
                    if iso is not None:
                        exif[34855] = int(iso)  # ISOSpeedRatings
                    if exposure_time is not None:
                        try:
                            ex_time = float(exposure_time)
                            if ex_time > 0:
                                if ex_time >= 1:
                                    exif[33434] = (int(round(ex_time * 1000)), 1000)  # ExposureTime
                                else:
                                    exif[33434] = (1, int(round(1 / ex_time)))
                        except Exception:
                            pass
                    if f_number is not None:
                        try:
                            fn = float(f_number)
                            if fn > 0:
                                exif[33437] = (int(round(fn * 10)), 10)  # FNumber
                        except Exception:
                            pass
                except Exception:
                    pass

            mode = img.mode
            if suffix in {'.jpg', '.jpeg'} and mode not in {'RGB', 'L'}:
                img = img.convert('RGB')
            try:
                exif_bytes = exif.tobytes()
                if suffix == '.webp':
                    save_kwargs = {'format': 'WEBP', 'exif': exif_bytes}
                    if mode == 'RGBA':
                        save_kwargs['lossless'] = True
                    else:
                        save_kwargs['quality'] = 96
                else:
                    save_kwargs = {'format': 'JPEG', 'exif': exif_bytes, 'quality': 92}
                img.save(image_path, **save_kwargs)
            except Exception:
                pass
    except Exception as exc:
        print(f'[cloud_sync] Could not inject EXIF into {image_path.name}: {exc}')


def _exif_datetime_from_text(value: str | None) -> str | None:
    """Return EXIF datetime text (YYYY:MM:DD HH:MM:SS) from ISO/date text."""
    text = str(value or '').strip()
    if not text:
        return None
    try:
        normalized = text.replace('Z', '+00:00')
        parsed = datetime.fromisoformat(normalized)
        return parsed.strftime('%Y:%m:%d %H:%M:%S')
    except Exception:
        pass
    try:
        if 'T' in text:
            date_part, time_part = text.split('T', 1)
        elif ' ' in text:
            date_part, time_part = text.split(' ', 1)
        else:
            date_part, time_part = text, '00:00:00'
        time_part = time_part.split('+', 1)[0].split('-', 1)[0].split('.', 1)[0]
        bits = [part for part in time_part.split(':') if part]
        while len(bits) < 3:
            bits.append('00')
        return f"{date_part.replace('-', ':')} {':'.join(bits[:3])}"
    except Exception:
        return None


def _load_obs_exif_fallback(observation_id: int, fallback_datetime: str | None = None) -> tuple[float | None, float | None, float | None, float | None, str | None]:
    """Return (lat, lon, altitude, gps_accuracy, datetime_str) from local observation data."""
    try:
        obs = ObservationDB.get_observation(observation_id)
        if not obs:
            return None, None, None, None, fallback_datetime
        lat = obs.get('gps_latitude')
        lon = obs.get('gps_longitude')
        altitude = obs.get('gps_altitude')
        accuracy = obs.get('gps_accuracy')
        datetime_str = str(
            obs.get('captured_at')
            or obs.get('date')
            or fallback_datetime
            or ''
        ).strip() or None
        return (float(lat) if lat is not None else None,
                float(lon) if lon is not None else None,
                float(altitude) if altitude is not None else None,
                float(accuracy) if accuracy is not None else None,
                datetime_str)
    except Exception:
        return None, None, None, None, fallback_datetime


def _pull_injected_captured_at_key(image_id: int | str) -> str:
    return f'cloud_image_pull_injected_captured_at:{int(image_id)}'


_CLOUD_HELD_CAPTURED_AT = 'cloud'


def _record_pull_injected_captured_at(image_id: int | str, remote_captured_at) -> None:
    """Remember the capture time a pull derived for an image the cloud left NULL.

    The pull writes the observation datetime into a downloaded field image's
    EXIF, and ``ImageDB.add_image`` reads it back as ``captured_at``. That
    value is not a user edit; recording it lets the push tell it apart from
    one (see ``_captured_at_is_pull_injected``).
    """
    try:
        key = _pull_injected_captured_at_key(image_id)
    except (TypeError, ValueError):
        return
    # The cloud held a capture time: record that, so the legacy
    # observation-datetime fallback never applies to this image.
    value = _CLOUD_HELD_CAPTURED_AT
    try:
        if remote_captured_at is None:
            conn = get_connection()
            try:
                row = conn.execute(
                    'SELECT captured_at FROM images WHERE id = ?', (int(image_id),)
                ).fetchone()
            finally:
                conn.close()
            value = str((row[0] if row else '') or '').strip()
        SettingsDB.set_setting(key, value)
    except Exception as exc:
        # Best effort: without the record the push falls back to the
        # observation-datetime comparison in _captured_at_is_pull_injected.
        print(f'[cloud_sync] Warning: could not record pulled capture time for image {image_id}: {exc}')


def _local_wall_clock_text(value) -> str:
    text = str(value or '').strip().replace('T', ' ')
    return text[:19] if len(text) >= 19 else ''


def _captured_at_is_pull_injected(img: dict | None) -> bool:
    """True when the local ``captured_at`` is the value a pull injected.

    Uses the value recorded at pull. A recovery copy pulled before that record
    existed falls back to the same source the pull used: the observation
    datetime (``_load_obs_exif_fallback``), compared as wall-clock text the
    way the EXIF round trip stores it. Any other local value is an edit.
    """
    row = dict(img or {})
    local_text = _local_wall_clock_text(row.get('captured_at'))
    if not local_text:
        return False
    try:
        recorded = SettingsDB.get_setting(_pull_injected_captured_at_key(row.get('id')), None)
    except (TypeError, ValueError):
        recorded = None
    if recorded is not None and str(recorded).strip():
        # 'cloud': the cloud held a capture time at pull; nothing was injected.
        return _local_wall_clock_text(recorded) == local_text
    source_role = str(row.get('source_role') or '').strip().lower()
    file_purpose = str(row.get('file_purpose') or '').strip().lower()
    if source_role != 'cloud_recovery_cache' and file_purpose != 'cache':
        return False
    if str(row.get('image_type') or 'field').strip().lower() != 'field':
        return False
    try:
        observation_id = int(row.get('observation_id'))
    except (TypeError, ValueError):
        return False
    injected = _load_obs_exif_fallback(observation_id)[4]
    if not injected:
        return False
    # The pull wrote the observation datetime's wall-clock text, dropping any
    # offset (a cloud value arrives as UTC). The observation editor may have
    # re-saved that datetime since as naive local time, so also compare its
    # UTC wall-clock text.
    candidates = {_local_wall_clock_text(injected)}
    try:
        parsed = datetime.fromisoformat(str(injected).strip().replace('Z', '+00:00'))
        if parsed.tzinfo is None:
            parsed = parsed.astimezone()
        candidates.add(parsed.astimezone(timezone.utc).strftime('%Y-%m-%d %H:%M:%S'))
    except (TypeError, ValueError, OverflowError, OSError):
        pass
    return local_text in candidates
