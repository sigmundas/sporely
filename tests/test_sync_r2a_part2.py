"""R2a part 2 of the desktop sync executor redesign: one per-row child
reconciler for push, pull and Download from Cloud, from one inventory read
per observation; child baselines written one row at a time.

The cloud is the shared PostgREST double of ``test_sync_key_child_identity``
(child ``row_version`` and the inventory RPC, option B). A mock transport:
these tests prove the client flow, not live server behaviour.

Design: docs/plans/active/2026-12-17-desktop-sync-executor-redesign.md §11.4
(R2a), §11.8.
"""

from __future__ import annotations

from pathlib import Path

from database import observation_sync_state as state
from database.models import ImageDB, MeasurementDB
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    ChildCloud,
    _create_full,
    _image,
    _measurement,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync


def _baseline(obs_id: int, kind: str, cloud_id) -> tuple[dict, int | None] | None:
    conn = get_connection()
    try:
        return state.child_baseline_row(conn.cursor(), obs_id, kind, str(cloud_id))
    finally:
        conn.close()


def _reviews(obs_id: int) -> dict:
    conn = get_connection()
    try:
        return state.review_ids(conn.cursor(), obs_id)
    finally:
        conn.close()


def _inventory_reads(cloud: ChildCloud) -> list[dict]:
    return [r for r in cloud.requests if r["path"] == "rpc/get_observation_child_inventory"
            and r["payload"] != {"p_observation_id": 0}]


def _linked_full(tmp_path):
    cloud = ChildCloud()
    obs_id, image_id, measurement_id = _create_full(tmp_path)
    assert _push(cloud.client())["errors"] == []
    return cloud, obs_id, image_id, measurement_id, str(_row("observations", obs_id)["cloud_id"])


# ── One inventory read per observation ───────────────────────────────────────


def test_a_pull_reads_each_candidates_children_once_and_never_by_rest(two_desktops, tmp_path):
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    cloud.requests.clear()

    _pull(cloud.client(), full=True)

    assert [r["payload"] for r in _inventory_reads(cloud)] == [{"p_observation_id": int(obs_cloud_id)}]
    assert not [r for r in cloud.requests if r["method"] == "GET"
                and r["table"] in ("observation_images", "spore_measurements")], "no separate child reads"


def test_a_push_reads_each_observations_children_once(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    ImageDB.update_image(image_id, notes="desktop note")
    cloud.requests.clear()

    assert _push(cloud.client())["errors"] == []

    assert len(_inventory_reads(cloud)) == 1
    assert not [r for r in cloud.requests if r["method"] == "GET" and r["table"] == "observation_images"
                and any(column == "observation_id" for column, _ in r.get("params") or [])]


# ── Per-row baselines, never a bulk one ──────────────────────────────────────


def test_every_created_child_row_has_its_own_baseline_at_its_version(two_desktops, tmp_path):
    cloud, obs_id, image_id, measurement_id, _obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    [measurement] = cloud.rows("spore_measurements")

    assert _baseline(obs_id, "photo", photo["id"]) is not None
    snapshot, version = _baseline(obs_id, "measurement", measurement["id"])
    assert version == measurement["row_version"], "the created row, at its version"
    assert str(_row("spore_measurements", measurement_id)["cloud_id"]) == str(measurement["id"])


def test_a_measurement_create_installs_its_link_in_the_commit_that_consumes_its_record(
        two_desktops, tmp_path, monkeypatch):
    """S4b 1.13: no state where the record is gone and the row unlinked."""
    from utils.cloud_sync_impl import sync_commit

    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    new_id = _measurement(image_id, length=12.0)
    seen = []
    real = sync_commit.acknowledge_child_op

    def recording(op, **kwargs):
        result = real(op, **kwargs)
        if op.op == "create" and op.kind == "measurement":
            conn = get_connection()
            try:
                linked = conn.execute("SELECT cloud_id FROM spore_measurements WHERE id = ?",
                                      (new_id,)).fetchone()[0]
                record = state.load_child_op(conn.cursor(), "measurement", op.unit_key)
            finally:
                conn.close()
            seen.append((bool(linked), record is None))
        return result

    monkeypatch.setattr(sync_commit, "acknowledge_child_op", recording)
    import utils.cloud_sync_impl.child_identity as child_identity
    monkeypatch.setattr(child_identity, "acknowledge_child_op", recording)

    assert _push(cloud.client())["errors"] == []

    assert seen == [(True, True)], "linked and consumed together"


def test_an_unchanged_row_with_an_old_baseline_version_is_rebaselined_by_the_read(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    # The same value written back elsewhere: a new version, no content change.
    cloud.edit_elsewhere("observation_images", photo["id"], notes=photo.get("notes"))
    new_version = cloud.rows("observation_images")[0]["row_version"]

    _pull(cloud.client(), full=True)

    assert _baseline(obs_id, "photo", photo["id"])[1] == new_version


# ── Pull: apply and insert-local, one row at a time ──────────────────────────


def test_a_cloud_only_measurement_is_inserted_with_its_baseline(two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    new = cloud.insert_legacy_row("spore_measurements", image_id=photo["id"], length_um=33.0, width_um=9.0,
                                  measurement_type="manual", sync_key="4b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a10")

    result = _pull(cloud.client(), full=True)

    assert result["errors"] == []
    [local] = [m for m in MeasurementDB.get_measurements_for_image(image_id)
               if str(m.get("cloud_id") or "") == str(new["id"])]
    assert local["length_um"] == 33.0
    assert _baseline(obs_id, "measurement", new["id"])[1] == new["row_version"]


def test_a_photo_kept_only_in_the_cloud_is_never_downloaded(two_desktops, tmp_path):
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    extra = cloud.insert_legacy_row("observation_images", observation_id=int(obs_cloud_id), image_type="field",
                                    storage_path=None, sync_key="5b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a11")
    stored = cloud_sync._parse_cloud_observation_snapshot(cloud_sync._load_cloud_observation_snapshot(obs_cloud_id))
    stored.pop("images", None)
    stored.pop("measurements", None)
    stored["accepted_asymmetry"] = {"cloud_only_images": [{"cloud_id": str(extra["id"]), "side": "cloud_only"}]}
    import json
    conn = get_connection()
    try:
        state.write_baseline(conn.cursor(), obs_id, obs_cloud_id, json.dumps(stored),
                             _row("observations", obs_id)["sync_link_generation"])
        conn.commit()
    finally:
        conn.close()

    cloud_sync.reconcile_children(cloud.client(), obs_id, obs_cloud_id, materialize=True)

    assert [img for img in ImageDB.get_images_for_observation(obs_id)
            if str(img.get("cloud_id") or "") == str(extra["id"])] == []


def test_a_linked_photo_the_cloud_observation_no_longer_holds_is_reviewed_never_unlinked(
        two_desktops, tmp_path):
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    cloud.tables["observation_images"] = [r for r in cloud.tables["observation_images"] if r["id"] != photo["id"]]
    cloud.tables["spore_measurements"].clear()

    result = _pull(cloud.client(), full=True)

    assert state.photo_unit(photo["id"]) in _reviews(obs_id)
    assert str(_row("images", image_id)["cloud_id"]) == str(photo["id"])
    assert cloud_sync.summarize_sync_issues(result["errors"])["conflicts"], result["errors"]


def test_download_from_cloud_never_replaces_an_existing_working_file(two_desktops, tmp_path):
    """V2: a working file is never overwritten in place (replacements are
    R2b's staged installs); only a missing file is downloaded."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    path = Path(_row("images", image_id)["filepath"])
    before = path.read_bytes()
    cloud.media_requests.clear()

    summary = cloud_sync.materialize_cloud_media_for_observation(cloud.client(), obs_id)

    assert summary["status"] == "ok", summary
    assert path.read_bytes() == before
    assert [m for m in cloud.media_requests if m[0] == "GET"] == []


def test_a_held_photo_never_stops_the_other_rows(two_desktops, tmp_path):
    """S4b 2.20: per-row outcomes."""
    cloud = ChildCloud()
    obs_id = _observation()
    first = _image(obs_id, tmp_path, image_type="field", name="a.jpg")
    second = _image(obs_id, tmp_path, image_type="field", name="b.jpg")
    assert _push(cloud.client())["errors"] == []
    rows = {r["id"]: r for r in cloud.rows("observation_images")}
    first_cloud = _row("images", first)["cloud_id"]
    second_cloud = _row("images", second)["cloud_id"]
    cloud_sync.record_child_review(obs_id, [state.photo_unit(first_cloud)], reasons=["test"])
    cloud.edit_elsewhere("observation_images", int(first_cloud), notes="web one")
    cloud.edit_elsewhere("observation_images", int(second_cloud), notes="web two")
    assert rows

    _pull(cloud.client(), full=True)

    assert _row("images", first)["notes"] != "web one", "the reviewed photo is held"
    assert _row("images", second)["notes"] == "web two", "the other photo is applied"


# ── Removals per observation ─────────────────────────────────────────────────


def _tombstone(cloud_image_id: str) -> dict | None:
    conn = get_connection()
    try:
        conn.row_factory = __import__("sqlite3").Row
        row = conn.execute("SELECT * FROM image_tombstones WHERE deleted_cloud_id = ?",
                           (cloud_image_id,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def _insert_tombstone(cloud_image_id: str, **values) -> None:
    columns = {"deleted_cloud_id": cloud_image_id, "deleted_at": "2026-05-02 10:00:00", **values}
    conn = get_connection()
    try:
        conn.execute(f"INSERT INTO image_tombstones ({', '.join(columns)}) "
                     f"VALUES ({', '.join('?' for _ in columns)})", tuple(columns.values()))
        conn.commit()
    finally:
        conn.close()


def test_an_older_builds_observed_cloud_removals_are_reclassified_once(two_desktops, tmp_path):
    """Round-2 item 7: an older build wrote a removal it only observed in the
    cloud as pending; this build marks those synced once (never sends them
    as this device's removal) and leaves the user's own removals queued."""
    from database.models import reclassify_observed_remote_removals

    _insert_tombstone("observed", deleted_storage_path="user/obs/a.jpg", filepath="/photos/a.jpg")
    _insert_tombstone("moved", deleted_storage_path="/photos/b.jpg", filepath="/photos/b.jpg")
    _insert_tombstone("deleted-here", deleted_storage_path="user/obs/c.jpg", local_image_id=7)
    _insert_tombstone("cloud-copy", deleted_storage_path=None)
    retained = _image(_observation(), tmp_path, image_type="field", name="retained.jpg")
    conn = get_connection()
    try:
        conn.execute("UPDATE images SET cloud_id = 'cloud-copy' WHERE id = ?", (retained,))
        conn.commit()
    finally:
        conn.close()
    _insert_tombstone("observed-fileless", deleted_storage_path=None)

    assert reclassify_observed_remote_removals() == 2
    assert _tombstone("observed")["delete_synced_at"] == "2026-05-02 10:00:00"
    assert _tombstone("observed-fileless")["delete_synced_at"], \
        "nothing proves a file-less record was decided here (challenge item 3)"
    assert all(_tombstone(cid)["delete_synced_at"] is None for cid in ("moved", "deleted-here", "cloud-copy"))

    _insert_tombstone("observed-later", deleted_storage_path="user/obs/d.jpg")
    assert reclassify_observed_remote_removals() == 0, "once per database"
    assert _tombstone("observed-later")["delete_synced_at"] is None


def test_a_fresh_local_deletion_over_a_synced_record_is_sent(two_desktops, tmp_path):
    """Round-2 item 7: deleting a photo again here, over an earlier synced
    (or observed) record of its cloud row, is a new pending removal."""
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    cloud_image_id = str(_row("images", image_id)["cloud_id"])
    _insert_tombstone(cloud_image_id, deleted_at="2026-01-01 00:00:00",
                      delete_synced_at="2026-01-01 00:00:00", local_observation_id=obs_id)

    ImageDB.delete_image(image_id)

    record = _tombstone(cloud_image_id)
    assert record["delete_synced_at"] is None
    assert record["deleted_at"] != "2026-01-01 00:00:00"
    assert int(record["local_image_id"]) == image_id
    _push(cloud.client())
    assert cloud.rows("observation_images")[0]["deleted_at"]


def test_a_queued_removal_is_sent_by_its_observations_quiet_push(two_desktops, tmp_path):
    """Round-1 item 11: removals are each observation's own work; a sync with
    nothing else to do still visits the observation and sends it."""
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    second = _image(obs_id, tmp_path, image_type="field", name="second.jpg")
    assert _push(cloud.client())["errors"] == []
    cloud_image_id = str(_row("images", second)["cloud_id"])

    ImageDB.delete_image(second)
    conn = get_connection()
    try:
        conn.execute("UPDATE observations SET sync_status = 'synced' WHERE id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    _push(cloud.client())

    removed = [row for row in cloud.rows("observation_images") if str(row["id"]) == cloud_image_id]
    assert removed and removed[0]["deleted_at"]
    assert _tombstone(cloud_image_id)["delete_synced_at"]


# ── Owner decision 2026-12-21: a kept photo keeps its mark when moved ───────


def test_a_photo_kept_only_on_this_device_keeps_that_mark_when_moved(two_desktops, tmp_path):
    from tests.test_sync_r2a_children import _review

    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    target = _observation(genus="Russula", species="emetica")
    assert _push(cloud.client())["errors"] == []
    kept = _image(obs_id, tmp_path, image_type="field", name="kept.jpg")
    kept_measurement = _measurement(kept, length=12.0)
    _review(obs_id, ["images", "measurements"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    specs = [spec for spec in cloud_sync.choice_specs(detail)
             if spec["kind"] in {"image", "measurement"} and spec.get("side") == "local_only"]
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "keep_local"} for spec in specs]})
    photos = len(cloud.rows("observation_images"))
    measurements = len(cloud.rows("spore_measurements"))

    assert ImageDB.move_images_to_observation([kept], obs_id, target) == 1
    _push(cloud.client())
    _push(cloud.client())

    assert len(cloud.rows("observation_images")) == photos, "the moved kept photo is never uploaded"
    assert len(cloud.rows("spore_measurements")) == measurements, "nor its measurement"
    assert kept in cloud_sync.kept_only_on_this_device()[0]
    assert kept_measurement in cloud_sync.kept_only_on_this_device()[1]


# ── Apply inserts the cloud rows chosen for download ────────────────────────


def _jobs(obs_id: int) -> set[str]:
    conn = get_connection()
    try:
        return {str(row[0]) for row in conn.execute(
            "SELECT job FROM observation_sync_pending_jobs WHERE observation_id = ?", (obs_id,)).fetchall()}
    finally:
        conn.close()


def test_apply_inserts_the_downloaded_photo_and_measurement_and_recomputes_statistics(two_desktops, tmp_path,
                                                                                       monkeypatch):
    """R4 review items 2 and 4: the rows chosen for download are inserted by
    the Apply itself, each with its own baseline at the version shown, and a
    requested statistics recompute includes them in the same transaction;
    the photo's bytes follow with the next sync."""
    from tests.test_sync_r2a_children import _review

    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    web_photo = cloud.insert_legacy_row(
        "observation_images", observation_id=int(obs_cloud_id), image_type="microscope",
        storage_path=photo["storage_path"], micro_category="spores", notes="from the web",
        sync_key="6b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a12")
    web_measurement = cloud.insert_legacy_row(
        "spore_measurements", image_id=web_photo["id"], length_um=41.0, width_um=12.0,
        measurement_type="manual", sync_key="7b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a13")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), spore_statistics="Spores: web")
    _review(obs_id, ["images", "measurements", "spore_statistics"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    chosen = [spec for spec in cloud_sync.choice_specs(detail)
              if spec["kind"] in {"image", "measurement"} and spec.get("side") == "cloud_only"]
    assert {spec["cloud_id"] for spec in chosen} == {str(web_photo["id"]), str(web_measurement["id"])}
    plan = {"baseline": detail["plan_baseline"], "items": [{**spec, "choice": "download"} for spec in chosen]}
    assert (detail.get("derived_statistics") or {}).get("status") == "recompute_from_measurements"
    plan["derived_statistics"] = "recompute_from_measurements"
    statistics_before = _row("observations", obs_id)["spore_statistics"]

    result = cloud_sync.apply_resolution(obs_id, plan)

    assert result["downloads"]
    [local_photo] = [img for img in ImageDB.get_images_for_observation(obs_id)
                     if str(img.get("cloud_id") or "") == str(web_photo["id"])]
    assert local_photo["notes"] == "from the web" and not local_photo["filepath"]
    [local_measurement] = [m for m in MeasurementDB.get_measurements_for_image(local_photo["id"])
                           if str(m.get("cloud_id") or "") == str(web_measurement["id"])]
    assert local_measurement["length_um"] == 41.0
    assert _baseline(obs_id, "photo", web_photo["id"])[1] == web_photo["row_version"]
    assert _baseline(obs_id, "measurement", web_measurement["id"])[1] == web_measurement["row_version"]
    assert {"mosaic", "spore_summary"} <= _jobs(obs_id)
    assert not {u for u in _reviews(obs_id) if u.split(":", 1)[0] in {"images", "measurements"}}
    statistics = str(_row("observations", obs_id)["spore_statistics"])
    assert statistics != str(statistics_before) and "41" in statistics, statistics

    import shutil
    source = _row("images", _image_id)["filepath"]
    monkeypatch.setattr(cloud_sync.SporelyCloudClient, "download_image_file",
                        lambda self, key, target: shutil.copyfile(source, target))
    client = cloud.client()
    cloud_sync.pull_all(client, remote_obs=client.list_remote_observations(), sync_calibrations=False,
                        materialize_remote_images=True, full_pull=False)

    path = _row("images", local_photo["id"])["filepath"]
    assert path and Path(path).exists(), "the next sync that downloads photos fetches its bytes"


def test_a_measurement_whose_photo_is_not_downloaded_cannot_be_downloaded_alone(two_desktops, tmp_path):
    from tests.test_sync_r2a_children import _review

    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    web_photo = cloud.insert_legacy_row(
        "observation_images", observation_id=int(obs_cloud_id), image_type="microscope",
        storage_path=photo["storage_path"], sync_key="8b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a14")
    cloud.insert_legacy_row("spore_measurements", image_id=web_photo["id"], length_um=41.0, width_um=12.0,
                            measurement_type="manual", sync_key="9b0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a15")
    _review(obs_id, ["images", "measurements"])
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    items = [{**spec, "choice": "download" if spec["kind"] == "measurement" else "keep_cloud"}
             for spec in cloud_sync.choice_specs(detail)
             if spec["kind"] in {"image", "measurement"} and spec.get("side") == "cloud_only"]

    import pytest
    with pytest.raises(cloud_sync.CloudSyncError, match="photo"):
        cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"], "items": items})
    assert not [m for m in MeasurementDB.get_measurements_for_observation(obs_id) if m.get("cloud_id")
                and str(m["cloud_id"]) not in {str(r["id"]) for r in cloud.rows("spore_measurements")[:1]}]


# ── Codex challenge round 1 (R2a part 2) regressions ────────────────────────


def _baseline_local_id(kind: str, cloud_id) -> int | None:
    conn = get_connection()
    try:
        row = conn.execute("SELECT local_id FROM child_sync_baselines WHERE kind = ? AND cloud_id = ?",
                           (kind, str(cloud_id))).fetchone()
        return row[0] if row else None
    finally:
        conn.close()


def test_an_inserted_measurements_baseline_holds_its_own_local_id(two_desktops, tmp_path):
    """Item 19: ``lastrowid`` is read before the job rows move it."""
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    new = cloud.insert_legacy_row("spore_measurements", image_id=photo["id"], length_um=33.0, width_um=9.0,
                                  measurement_type="manual", sync_key="ab0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a16")
    conn = get_connection()
    try:
        conn.execute("DELETE FROM observation_sync_pending_jobs")   # (so the job rows are new inserts)
        conn.commit()
    finally:
        conn.close()

    _pull(cloud.client(), full=True)

    [local] = [m for m in MeasurementDB.get_measurements_for_image(image_id)
               if str(m.get("cloud_id") or "") == str(new["id"])]
    assert _baseline_local_id("measurement", new["id"]) == local["id"]


def test_an_older_read_never_rolls_back_a_newer_acknowledged_row(two_desktops, tmp_path):
    """Item 7: another pass acknowledged a newer version meanwhile."""
    from utils.cloud_sync_impl.sync_commit import commit_child_apply

    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    old = dict(photo)
    cloud.edit_elsewhere("observation_images", photo["id"], notes="web v2")
    _pull(cloud.client(), full=True)
    newer = _baseline(obs_id, "photo", photo["id"])
    assert newer[1] > old["row_version"]
    row = _row("observations", obs_id)

    result = commit_child_apply(
        observation_id=obs_id, cloud_observation_id=obs_cloud_id, link_generation=row["sync_link_generation"],
        kind="photo", unit_key=state.photo_unit(photo["id"]), cloud_id=str(photo["id"]), local_id=image_id,
        row_version=old["row_version"], baseline=cloud_sync.photo_baseline_of(old), apply=None)

    assert not result.committed and result.reason == "older_read"
    assert _baseline(obs_id, "photo", photo["id"]) == newer


def test_a_new_measurement_is_never_created_under_a_photo_moved_to_another_observation(two_desktops, tmp_path):
    """Item 4: a parent the observation's inventory does not hold is read
    again; one the cloud moved elsewhere gets no new measurement."""
    cloud, obs_id, image_id, _m, _obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    count = len(cloud.rows("spore_measurements"))
    _measurement(image_id, length=14.0)
    cloud.edit_elsewhere("observation_images", photo["id"], observation_id=987654)
    conn = get_connection()
    try:
        # A photo with no baseline (an older profile): its absence opens no
        # review that would hold the create anyway.
        conn.execute("DELETE FROM child_sync_baselines WHERE kind = 'photo'")
        conn.commit()
    finally:
        conn.close()

    _push(cloud.client())

    assert len(cloud.rows("spore_measurements")) == count


def test_a_photo_under_review_is_left_out_of_the_byte_pass(two_desktops, tmp_path):
    """Item 6: a held or reviewed photo's bytes wait with its row."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    cloud_sync.record_child_review(obs_id, [state.photo_unit(photo["id"])], reasons=["test"])
    client = cloud.client()
    ctx = cloud_sync.begin_child_pass(client, obs_id, obs_cloud_id)

    cloud_sync.reconcile_child_photos(client, ctx, send=cloud_sync.CHILD_SEND_ALL)

    assert image_id in ctx.decided_photo_ids


def test_an_incoming_measurement_is_not_inserted_under_a_photo_that_moved_here_meanwhile(
        two_desktops, tmp_path, monkeypatch):
    """Item 8: the parent is checked again in the insert's transaction."""
    from utils.cloud_sync_impl import child_reconcile

    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    elsewhere = _image(_observation(genus="Russula", species="emetica"), tmp_path, image_type="microscope",
                       name="elsewhere.jpg")
    new = cloud.insert_legacy_row("spore_measurements", image_id=photo["id"], length_um=33.0, width_um=9.0,
                                  measurement_type="manual", sync_key="bb0d6f3e-1c2a-4f5e-8a7b-6c5d4e3f2a17")
    monkeypatch.setattr(child_reconcile, "_local_photo_id_for_cloud", lambda *_a: elsewhere)

    ctx = cloud_sync.reconcile_children(cloud.client(), obs_id, obs_cloud_id, materialize=False)

    assert any("changed here meanwhile" in message for message in ctx.held)
    assert not [m for m in MeasurementDB.get_measurements_for_image(elsewhere)
                if str(m.get("cloud_id") or "") == str(new["id"])]


def test_a_linked_photo_takes_the_clouds_ingest_method(two_desktops, tmp_path):
    """Item 18: provenance the desktop never sends is adopted on every pull."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    [photo] = cloud.rows("observation_images")
    for row in cloud.tables["observation_images"]:
        if row["id"] == photo["id"]:
            row["ingest_method"] = "camera"

    cloud_sync.reconcile_children(cloud.client(), obs_id, obs_cloud_id, materialize=False)

    assert _row("images", image_id)["ingest_method"] == "camera"
