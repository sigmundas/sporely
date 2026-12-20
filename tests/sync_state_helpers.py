"""Shared test helpers for the B2 local sync state (review is its own state)."""
from __future__ import annotations

import sqlite3


def under_review(row: dict, db_path=None) -> bool:
    """Whether the observation in ``row`` (a local row with ``id``) is under
    review. Replaces the retired ``conflict_review_pending`` marker column."""
    if "under_review" in row:
        return bool(row["under_review"])
    if db_path is not None:
        conn = sqlite3.connect(db_path)
        try:
            return bool(conn.execute(
                "SELECT 1 FROM observation_sync_reviews WHERE observation_id = ? LIMIT 1",
                (int(row["id"]),),
            ).fetchone())
        finally:
            conn.close()
    from utils import cloud_sync

    return cloud_sync._observation_under_review(int(row["id"]))


def seed_baseline(connection_or_path, cloud_id: str, snapshot: str) -> None:
    """Store a baseline for ``cloud_id`` directly (B2: the
    ``observation_sync_baselines`` table, which replaced the settings keys),
    bound to the observation linked to it when there is one."""
    from database import observation_sync_state as state

    owns = not isinstance(connection_or_path, sqlite3.Connection)
    conn = sqlite3.connect(connection_or_path) if owns else connection_or_path
    try:
        cursor = conn.cursor()
        state.ensure_observation_sync_state_schema(cursor)
        linked = state.linked_observation(cursor, cloud_id)
        state.write_baseline(
            cursor, linked[0] if linked else None, cloud_id, snapshot, linked[1] if linked else 0,
        )
        if owns:
            conn.commit()
    finally:
        if owns:
            conn.close()


def baseline_text(connection_or_path, cloud_id: str):
    """The stored baseline text for ``cloud_id`` (or None)."""
    owns = not isinstance(connection_or_path, sqlite3.Connection)
    conn = sqlite3.connect(connection_or_path) if owns else connection_or_path
    try:
        row = conn.execute(
            "SELECT snapshot FROM observation_sync_baselines WHERE cloud_id = ?", (cloud_id,),
        ).fetchone()
        return row
    except sqlite3.OperationalError:
        return None
    finally:
        if owns:
            conn.close()


def committing(store):
    """Wrap a mocked snapshot store so it runs the ``commit=`` the sync
    hands it (B2: the baseline and the settled state are one commit)."""
    def wrapped(*args, **kwargs):
        result = store(*args, **kwargs)
        commit = kwargs.get("commit")
        if commit is not None:
            return commit("{}")
        return result
    return wrapped


def patch_commit(monkeypatch, on_settle):
    """Replace ``commit_sync_result`` in the facade by a recorder for mocked
    harnesses: it runs ``apply`` with no cursor and reports each settle as
    ``on_settle(observation_id, cloud_id)``."""
    from utils import cloud_sync
    from utils.cloud_sync_impl.sync_commit import CommitResult

    def fake_commit(guard, **kwargs):
        apply = kwargs.get("apply")
        applied = apply(None) if apply is not None else None
        if kwargs.get("settle"):
            on_settle(guard.observation_id, guard.cloud_id)
        return CommitResult(True, "", applied)
    monkeypatch.setattr(cloud_sync, "commit_sync_result", fake_commit)


def record_review_like_the_push(client, obs_id: int, obs_cloud_id: str, extra_units=()) -> set[str]:
    """Open the review the push gate records for this row: the units whose
    fields changed on both sides (the review rule protects exactly them),
    plus ``extra_units`` (``images`` for a media conflict)."""
    import json

    from database.models import ObservationDB
    from utils import cloud_sync

    snapshot = json.loads(cloud_sync._load_cloud_observation_snapshot(str(obs_cloud_id)) or "{}")
    baseline = cloud_sync._baseline_observation_compare_payload(snapshot.get("observation") or {})
    changes = cloud_sync._analyze_observation_field_changes(
        ObservationDB.get_observation(int(obs_id)), client.get_observation(str(obs_cloud_id)), baseline,
    )
    units = set(cloud_sync._review_units_for_conflict_fields(changes.get("conflict_fields") or ())) | set(extra_units)
    cloud_sync._record_observation_review(int(obs_id), units)
    return units


def linked_observation_for(cloud_id: str) -> int:
    """The local observation linked to ``cloud_id`` in the test database,
    created when there is none (S4: a child write is authorized against the
    binding of its observation)."""
    from database.schema import get_connection

    conn = get_connection()
    try:
        row = conn.execute("SELECT id FROM observations WHERE cloud_id = ?", (str(cloud_id),)).fetchone()
        if row is None:
            cursor = conn.execute("INSERT INTO observations (cloud_id, date) VALUES (?, ?)", (str(cloud_id), "2026-01-01"))
            observation_id = int(cursor.lastrowid)
        else:
            observation_id = int(row[0])
        conn.commit()
        return observation_id
    finally:
        conn.close()


def stub_child_create_records(monkeypatch) -> list:
    """For payload-shaping unit tests that drive ``create_child_row`` with a
    fake transport and no linked local observation: the create's operation
    record (S4b) is replaced by a stand-in, so the test sees only the request
    it shapes. Returns the stand-in operations created."""
    from utils.cloud_sync_impl import child_identity
    from utils.cloud_sync_impl.sync_writer import ChildOp

    made: list = []

    def authorize(table, local_row, body, sync_key):
        kind = child_identity._CREATE_KINDS[child_identity._spec(table).cloud_table]
        op = ChildOp(op_id=len(made) + 1, observation_id=0, kind=kind,
                     unit_key=f"{kind}:local:{(local_row or {}).get('id')}", op="create",
                     authority="automatic", link_generation=0, expected_row_version=None,
                     sent=dict(body), before={}, sync_key=sync_key)
        made.append(op)
        return op

    monkeypatch.setattr(child_identity, "_authorize_create", authorize)
    for name in ("mark_child_op_sending", "acknowledge_child_op", "abandon_child_op", "hold_child_op_uncertain"):
        monkeypatch.setattr(child_identity, name, lambda *a, **k: True)
    return made


def route_tombstones_to_fake(monkeypatch) -> None:
    """For older harness fakes that record a photo removal as their own
    ``soft_delete_image``: the per-row tombstone sender is routed to it. A
    client without one keeps the real sender (tested against the versioned
    double in ``test_sync_r2a_children``)."""
    import utils.cloud_sync_impl.reconcile_child as reconcile_child

    real = reconcile_child.send_photo_tombstone

    def _send(client, tombstone):
        record = getattr(client, "soft_delete_image", None)
        if record is None:
            return real(client, tombstone)
        record(tombstone["deleted_cloud_id"], tombstone["deleted_at"])
        return True

    monkeypatch.setattr(reconcile_child, "send_photo_tombstone", _send)


def inventory_from_reads(client, obs_cloud_id):
    """``get_observation_child_inventory`` for older test doubles that keep
    their cloud rows behind ``get_observation`` / ``pull_image_metadata`` /
    ``pull_measurements_for_images``: the double's own rows, as the one
    snapshot the server would answer (production has no such fallback)."""
    observation = client.get_observation(str(obs_cloud_id))
    if observation is None:
        return None
    try:
        images = client.pull_image_metadata(str(obs_cloud_id), include_deleted_for_sync=True) or []
    except TypeError:
        images = client.pull_image_metadata(str(obs_cloud_id)) or []
    images = [dict(row or {}) for row in images]
    ids = [str(row.get("id") or "").strip() for row in images if str(row.get("id") or "").strip()]
    fetch = getattr(client, "pull_measurements_for_images", None)
    measurements = [dict(row or {}) for row in (fetch(ids) or [])] if callable(fetch) and ids else []
    return {"observation": dict(observation or {}), "complete": True, "images": images,
            "measurements": measurements}
