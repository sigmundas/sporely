"""Shared test helpers for the B2 local sync state (review is its own state)."""
from __future__ import annotations

import json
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
        if linked:
            # Child arrays seed one baseline per child row (R2a: an
            # observation baseline stores none).
            try:
                document = json.loads(snapshot)
            except (TypeError, ValueError):
                document = {}
            for part, kind in state.CHILD_PARTS.items():
                if isinstance(document, dict) and isinstance(document.get(part), list):
                    cursor.execute("DELETE FROM child_sync_baselines WHERE observation_id = ? AND kind = ?",
                                   (linked[0], kind))
                for element in (document.get(part) if isinstance(document, dict) else None) or []:
                    if isinstance(element, dict) and str(element.get("id") or "").strip():
                        version = element.get("row_version")
                        state.write_child_baseline(
                            cursor, kind=kind, cloud_id=str(element["id"]).strip(), observation_id=linked[0],
                            link_generation=linked[1], local_id=None,
                            row_version=version if isinstance(version, int) else None, snapshot=dict(element))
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
    import utils.cloud_sync_impl.photo_release as photo_release

    real = photo_release.send_photo_tombstone

    def _send(client, tombstone):
        record = getattr(client, "soft_delete_image", None)
        if record is None:
            return real(client, tombstone)
        record(tombstone["deleted_cloud_id"], tombstone["deleted_at"])
        return photo_release.TOMBSTONE_NOTHING

    monkeypatch.setattr(photo_release, "send_photo_tombstone", _send)


def inventory_from_reads(client, obs_cloud_id):
    """``get_observation_child_inventory`` for older test doubles that keep
    their cloud rows behind ``get_observation`` / ``pull_image_metadata`` /
    ``pull_measurements_for_images``: the double's own rows, as the one
    snapshot the server would answer (production has no such fallback)."""
    getter = getattr(client, "get_observation", None)
    try:
        observation = getter(str(obs_cloud_id)) if callable(getter) else None
    except Exception:
        observation = None
    # (A double that stores only the children: the parent is taken to exist.)
    observation = observation if isinstance(observation, dict) and observation else {"id": obs_cloud_id}
    puller = getattr(client, "pull_image_metadata", None)
    if not callable(puller):
        images = []
    else:
        try:
            images = puller(str(obs_cloud_id), include_deleted_for_sync=True) or []
        except TypeError:
            images = puller(str(obs_cloud_id)) or []
    images = [dict(row or {}) for row in images]
    ids = [str(row.get("id") or "").strip() for row in images if str(row.get("id") or "").strip()]
    fetch = getattr(client, "pull_measurements_for_images", None)
    measurements = [dict(row or {}) for row in (fetch(ids) or [])] if callable(fetch) and ids else []
    return {"observation": dict(observation or {}), "complete": True, "images": images,
            "measurements": measurements}


def push_photo_pass(client, obs, obs_cloud_id, remote_rows=None, *, prepare_photo_cb=None, held=None,
                    original_summary=None, summary_warnings=None, adoption_conflicts=None):
    """The child reconciler's photo pass of a media push for one observation
    (anchors, each photo's row and its bytes) over ``remote_rows`` (the
    observation's inventory photos; read from the double when not given).
    Returns the pass."""
    from utils.cloud_sync_impl import child_reconcile

    if remote_rows is None:
        remote_rows = inventory_from_reads(client, obs_cloud_id).get("images") or []
    measurements = []
    fetch = getattr(client, "pull_measurements_for_images", None)
    ids = [str(row.get("id")) for row in remote_rows or [] if str(row.get("id") or "")]
    if callable(fetch) and ids:
        try:
            measurements = [dict(row or {}) for row in (fetch(ids) or [])]
        except Exception:
            measurements = []
    child_pass = child_reconcile.ChildPass(
        observation_id=int(obs["id"]), obs_cloud_id=str(obs_cloud_id),
        photos={str(row.get("id")): dict(row) for row in remote_rows or [] if str(row.get("id") or "")},
        measurements={str(row.get("id")): dict(row) for row in measurements if str(row.get("id") or "")},
        prepare_photo_cb=prepare_photo_cb, original_summary=original_summary,
    )
    child_reconcile.reconcile_child_photos(client, child_pass, send=child_reconcile.CHILD_SEND_ALL)
    if isinstance(held, list):
        held.extend(child_pass.held)
    if isinstance(summary_warnings, list):
        summary_warnings.extend(child_pass.held + child_pass.failed)
    if isinstance(adoption_conflicts, list):
        adoption_conflicts.extend(child_pass.adoption_conflicts)
    return child_pass


def push_photos(client, obs, obs_cloud_id, remote_rows=None, **kwargs) -> bool:
    """``push_photo_pass``, settled: whether every photo's row and bytes went."""
    return push_photo_pass(client, obs, obs_cloud_id, remote_rows, **kwargs).settled


def one_photo_prepare(prepared_items, cleanup=None, warnings=()):
    """A per-photo preparation callback over a test's prepared items (the
    UI's ``prepare_cloud_sync_image_upload``): the item of the photo asked
    for, or ``None``."""
    by_id = {int(dict(item.get("image_row") or {}).get("id") or 0): item for item in prepared_items or []}

    def _prepare(observation, image_row, progress_cb=None):
        item = by_id.get(int(dict(image_row or {}).get("id") or 0))
        if item is not None:
            item = {**item, "image_row": {**dict(item.get("image_row") or {}), **dict(image_row or {})}}
        return item, cleanup, list(warnings)

    return _prepare


def seed_rows_baseline(cloud_id, remote, remote_images=None, remote_measurements=None, accepted_asymmetry=None) -> None:
    """Seed an observation baseline and, for a linked observation, one
    baseline per child row given (the unguarded seed helper; sync paths
    write child baselines one row at a time)."""
    from utils import cloud_sync

    cloud_sync._store_cloud_observation_snapshot(str(cloud_id), cloud_sync._cloud_observation_snapshot(
        dict(remote or {"id": cloud_id}), remote_images, remote_measurements,
        include_images=remote_images is not None, include_measurements=remote_measurements is not None,
        accepted_asymmetry=accepted_asymmetry,
    ))


def apply_cloud_photos(client, obs_cloud_id, observation_id, rows=None):
    """The pull's photo pass (no cloud write) over ``rows`` (else the
    double's own photos), then the observation's own baseline: the per-row
    successor of the old post-push bulk baseline."""
    from utils import cloud_sync
    from utils.cloud_sync_impl import child_reconcile

    if rows is None:
        rows = client.pull_image_metadata(str(obs_cloud_id)) or []
    child_pass = child_reconcile.ChildPass(
        observation_id=int(observation_id), obs_cloud_id=str(obs_cloud_id),
        photos={str(row.get("id")): dict(row) for row in rows if str(row.get("id") or "")}, measurements={},
    )
    child_reconcile.reconcile_child_photos(client, child_pass)
    cloud_sync._store_remote_snapshot(client, str(obs_cloud_id))
    return child_pass


def empty_child_pass(client, observation_id, obs_cloud_id, **_kwargs):
    """A stand-in for ``reconcile_children`` in a test that is not about the
    children: none read, none changed, settled."""
    from utils.cloud_sync_impl.child_reconcile import ChildPass

    return ChildPass(observation_id=int(observation_id), obs_cloud_id=str(obs_cloud_id), photos={},
                     measurements={})


def link_created_measurement(local_id, cloud_id) -> None:
    """What a landed measurement create's acknowledgement does locally (R2a:
    the link in the commit that consumes its record), for a test double that
    fakes ``push_measurement`` without the real create."""
    from utils import cloud_sync

    conn = cloud_sync.get_connection()      # (the connection a harness routes)
    try:
        conn.execute("UPDATE spore_measurements SET cloud_id = ? WHERE id = ? AND TRIM(COALESCE(cloud_id, '')) = ''",
                     (str(cloud_id), int(local_id)))
        conn.commit()
    finally:
        conn.close()


def inventory_from_photo_rows(client, obs_cloud_id):
    """``get_observation_child_inventory`` for a double that keeps its cloud
    photos behind a ``cloud_photo_rows(observation ids)`` data method: the
    observation's rows as the one snapshot the server would answer (R2a:
    there is no bulk child reader)."""
    cloud_value = str(obs_cloud_id)
    images = [dict(row or {}) for row in client.cloud_photo_rows([cloud_value]) or []
              if str((row or {}).get("observation_id") or cloud_value) == cloud_value]
    ids = [str(row.get("id") or "").strip() for row in images if str(row.get("id") or "").strip()]
    fetch = getattr(client, "pull_measurements_for_images", None)
    measurements = [dict(row or {}) for row in (fetch(ids) or [])] if callable(fetch) and ids else []
    getter = getattr(client, "get_observation", None)
    try:
        observation = getter(cloud_value) if callable(getter) else None
    except Exception:
        observation = None
    observation = observation if isinstance(observation, dict) and observation else {"id": obs_cloud_id}
    return {"observation": dict(observation), "complete": True, "images": images, "measurements": measurements}


def send_queued_removals(client) -> list[str]:
    """What a push does for every linked observation with a queued photo
    removal (R2a: removals are each observation's own work), after the
    push-start repair of old external-publish removals: its removals sent,
    warnings returned."""
    from utils import cloud_sync

    cloud_sync.reconcile_legacy_publish_exclusion_tombstones()
    conn = cloud_sync.get_connection()
    try:
        rows = conn.execute(
            "SELECT DISTINCT o.id, o.cloud_id FROM observations o JOIN image_tombstones t "
            "ON (t.local_observation_id = o.id OR t.deleted_observation_cloud_id = o.cloud_id) "
            "WHERE t.delete_synced_at IS NULL AND TRIM(COALESCE(o.cloud_id, '')) <> '' ORDER BY o.id"
        ).fetchall()
    finally:
        conn.close()
    from database import observation_sync_state as state

    warnings: list[str] = []
    token = state.set_child_write_guard({"guard": None})
    try:
        for observation_id, cloud_id in rows:
            # (A push reads the cloud observation first.)
            read = getattr(client, "get_observation", None)
            state.note_cloud_row(observation_id, (read(str(cloud_id)) if callable(read) else None) or {"id": cloud_id})
            warnings.extend(cloud_sync.push_observation_photo_removals(client, int(observation_id), str(cloud_id)))
    finally:
        state.reset_child_write_guard(token)
    return warnings


def jobs_done(client, observation_id: int, **_kwargs) -> dict:
    """``run_jobs`` for a double that stores no mosaic or summary rows: the
    outputs owed for the current inputs count as verified."""
    from database import observation_sync_state as state
    from utils import cloud_sync

    conn = cloud_sync.get_connection()
    try:
        cursor = conn.cursor()
        inputs = cloud_sync.load_job_inputs(cursor, int(observation_id))
        for job, digest in (inputs.digests if inputs is not None else {}).items():
            state.record_job_output(cursor, int(observation_id), job, account="test", cloud_id=inputs.cloud_id,
                                    link_generation=inputs.link_generation, input_digest=digest)
        conn.commit()
    finally:
        conn.close()
    return {}


def migrate_sync_state(connection) -> None:
    """Run the startup migration's sync-state part on a hand-built test
    schema (the app's only entry point, ``init_database``; a sync refuses a
    database it has not migrated: owner decision 2026-12-22)."""
    from database import observation_sync_state as state

    state.ensure_observation_sync_state_schema(connection.cursor())


def acknowledge_current_media(observation_id: int) -> str:
    """Test setup: acknowledge every photo of the observation as it is now
    (what a completed media sync leaves). Production acknowledges each photo
    from its own operation's outcome (R2b, ``acknowledge_photo_media``)."""
    from utils.cloud_sync_impl.media_signature import _local_cloud_media_signature
    from utils.cloud_sync_impl.sync_state import _store_local_cloud_media_signature

    signature = _local_cloud_media_signature(int(observation_id))
    _store_local_cloud_media_signature(int(observation_id), signature)
    return signature


def push_diff_fields(local, remote) -> list[str]:
    """The fields a push would send for ``local`` beside the acknowledged
    cloud row ``remote`` (the push's own change analysis)."""
    from utils import cloud_sync

    baseline = cloud_sync._baseline_observation_compare_payload(
        cloud_sync._observation_compare_payload(remote, local=False))
    local = cloud_sync._guard_local_location_precision(local, remote)
    return cloud_sync._analyze_observation_field_changes(local, remote, baseline)["local_only_fields"]
