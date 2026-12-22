"""Local image tombstones and queued measurement deletions (the photos' queue is sent per observation by ``reconcile_child.push_observation_photo_removals``).

Relocated verbatim from ``utils/cloud_sync.py`` (the compatibility facade)
in Stage S3 of the cloud-sync extraction.
"""

from __future__ import annotations

import sqlite3

from database.models import (
    _upsert_image_tombstone,
    get_image_tombstones_by_deleted_cloud_id,
    get_image_tombstones_by_local_image_id,
)
from database import observation_sync_state as state
from database.schema import get_connection

from utils.cloud_sync_impl.common import (
    _normalize_cloud_media_key,
    _safe_int,
)
from utils.cloud_sync_impl.progress import (
    _cloud_sync_current_summary,
    _increment_sync_summary,
)
from utils.cloud_sync_impl.reconciliation.values import _normalize_sync_key_value
from utils.cloud_sync_impl.sync_commit import AUTOMATIC, review_lock


def _local_tombstoned_cloud_image_ids(cloud_image_ids: list[str] | tuple[str, ...] | set[str] | None = None) -> set[str]:
    tombstones = get_image_tombstones_by_deleted_cloud_id(cloud_image_ids)
    return set(tombstones.keys())


def _local_tombstoned_local_image_ids(local_image_ids: list[int] | tuple[int, ...] | set[int] | None = None) -> set[int]:
    tombstones = get_image_tombstones_by_local_image_id(local_image_ids)
    return set(tombstones.keys())


def _queued_deletions(observation_id: int) -> list[dict]:
    """The measurement deletions the user made here, not sent yet."""
    conn = get_connection()
    try:
        deletions = state.queued_measurement_deletions(conn.cursor(), int(observation_id))
        conn.commit()
    finally:
        conn.close()
    return deletions


def _record_remote_image_tombstones(
    remote_images,
    *,
    local_observation_id: int | None = None,
    cloud_observation_id: str | None = None,
) -> set[str]:
    # Option A: keep the local active image row visible for now.
    # Recording the tombstone is enough to block reupload/recreation; local
    # hiding/deletion and any explicit confirmation flow stay deferred.
    rows = [dict(row or {}) for row in (remote_images or [])]
    tombstone_rows = [
        row
        for row in rows
        if str(row.get("id") or "").strip() and str(row.get("deleted_at") or "").strip()
    ]
    if not tombstone_rows:
        return set()

    tombstone_cloud_ids = [
        str(row.get("id") or "").strip()
        for row in tombstone_rows
        if str(row.get("id") or "").strip()
    ]
    existing_tombstones = get_image_tombstones_by_deleted_cloud_id(tombstone_cloud_ids)
    new_tombstone_cloud_ids = [
        cloud_id
        for cloud_id in dict.fromkeys(tombstone_cloud_ids)
        if cloud_id not in existing_tombstones
    ]
    _increment_sync_summary(_cloud_sync_current_summary(), 'images_deleted_remote', len(new_tombstone_cloud_ids))
    deleted_cloud_ids: set[str] = set()
    conn = get_connection()
    try:
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        try:
            cursor.execute("PRAGMA table_info(images)")
            image_columns = {str(row[1] or "") for row in cursor.fetchall()}
        except Exception:
            image_columns = set()

        has_cloud_id = "cloud_id" in image_columns
        select_columns = ["id"]
        for column in ("observation_id", "image_type", "filepath", "original_filepath"):
            if column in image_columns:
                select_columns.append(column)

        local_image_sql = (
            f"SELECT {', '.join(select_columns)} FROM images WHERE cloud_id = ? LIMIT 1"
            if has_cloud_id
            else None
        )
        # The lost-link fallback pairs by sync_key, never by a cloud
        # desktop_id: an integer id names a different row on another desktop.
        local_keyed_image_sql = (
            f"SELECT {', '.join(select_columns)} FROM images WHERE sync_key = ? LIMIT 1"
            if "sync_key" in image_columns
            else None
        )

        for remote_image in tombstone_rows:
            cloud_image_id = str(remote_image.get("id") or "").strip()
            deleted_at = str(remote_image.get("deleted_at") or "").strip()
            resolved_local_observation_id = None
            if local_observation_id is not None:
                local_observation_id_value = _safe_int(local_observation_id)
                if local_observation_id_value > 0:
                    resolved_local_observation_id = local_observation_id_value
            local_image_row = None
            if local_image_sql:
                local_image_row = cursor.execute(local_image_sql, (cloud_image_id,)).fetchone()
            remote_sync_key = _normalize_sync_key_value(remote_image.get("sync_key"))
            if local_image_row is None and local_keyed_image_sql and remote_sync_key:
                local_image_row = cursor.execute(
                    local_keyed_image_sql,
                    (remote_sync_key,),
                ).fetchone()

            image_type = None
            filepath = None
            original_filepath = None
            if local_image_row:
                local_image_data = dict(local_image_row)
                if resolved_local_observation_id is None and "observation_id" in local_image_data:
                    local_observation_id_value = _safe_int(local_image_data.get("observation_id"))
                    if local_observation_id_value > 0:
                        resolved_local_observation_id = local_observation_id_value
                image_type = str(local_image_data.get("image_type") or "").strip() or None
                filepath = str(local_image_data.get("filepath") or "").strip() or None
                original_filepath = str(local_image_data.get("original_filepath") or "").strip() or None

            # The review rule: a cloud deletion of a photo whose observation
            # is under review is no automatic decision; it waits (and is read
            # again by the next pull) until the user's resolution ends it.
            parent_id = resolved_local_observation_id
            if parent_id is None:
                parent_cloud_id = str(cloud_observation_id or remote_image.get("observation_id") or "").strip()
                if parent_cloud_id:
                    parent_row = cursor.execute(
                        "SELECT id FROM observations WHERE cloud_id = ?", (parent_cloud_id,),
                    ).fetchone()
                    parent_id = int(parent_row[0]) if parent_row else None
            if parent_id and review_lock(cursor, int(parent_id), [f'photo:{cloud_image_id}'], AUTOMATIC):
                continue        # the photo (or all photos) under review: it waits

            _upsert_image_tombstone(
                cursor,
                deleted_cloud_id=cloud_image_id,
                deleted_at=deleted_at,
                # Observed in the cloud, not decided here: nothing to send
                # (a later restore elsewhere is never removed again by it).
                delete_synced_at=deleted_at,
                intent="observed",
                deleted_storage_path=_normalize_cloud_media_key(remote_image.get("storage_path")) or None,
                deleted_observation_cloud_id=(
                    str(cloud_observation_id or remote_image.get("observation_id") or "").strip() or None
                ),
                local_observation_id=resolved_local_observation_id,
                # A remote deletion must not classify a matching active image
                # as locally deleted.  The upsert keeps any pre-existing ID
                # from a genuine local deletion via COALESCE.
                local_image_id=None,
                image_type=image_type,
                filepath=filepath,
                original_filepath=original_filepath,
            )
            deleted_cloud_ids.add(cloud_image_id)

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

    return deleted_cloud_ids


def _tombstoned_cloud_image_warning(local_id: int | None, cloud_image_id: str) -> str:
    return f"obs {int(local_id or 0)}: skipped cloud image {cloud_image_id} because it has a local tombstone"
