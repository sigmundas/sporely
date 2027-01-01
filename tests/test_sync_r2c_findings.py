"""R2c: the R2a part 2 Codex findings fixed locally (redesign §11.8).

The cloud is the shared PostgREST double of ``test_sync_key_child_identity``
(option B). A mock transport: these tests prove the client flow, not live
server behaviour.
"""

from __future__ import annotations

from database import observation_sync_state as state
from database.models import ObservationDB
from database.schema import get_connection
from tests.test_cloud_sync_interleavings import _pull
from tests.test_sync_key_child_identity import (
    _image,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from tests.test_sync_r2a_children import _review
from tests.test_sync_r2a_part2 import _linked_full, _reviews
from utils import cloud_sync


def _cloud_observation(cloud, obs_cloud_id):
    return next(row for row in cloud.rows("observations") if str(row["id"]) == str(obs_cloud_id))


def test_a_refused_child_read_still_sends_the_privacy_narrowing_alone(two_desktops, tmp_path):
    """Round 1 item 2: an inventory refusal stopped the observation's whole
    push, its privacy narrowing included."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    ObservationDB.update_observation(obs_id, sharing_scope="public")
    assert _push(cloud.client())["errors"] == []
    assert _cloud_observation(cloud, obs_cloud_id)["visibility"] == "public"
    cloud.inventory_limits = (0, 0)             # every read of its children refused: too_large

    ObservationDB.update_observation(obs_id, sharing_scope="private", notes="also a note")
    result = _push(cloud.client())

    row = _cloud_observation(cloud, obs_cloud_id)
    assert row["visibility"] == "private", "the narrowing went"
    assert row.get("notes") != "also a note", "nothing else of the observation went"
    assert any("too_large" in str(error) or "refused" in str(error) for error in result["errors"])
    assert _row("observations", obs_id)["sync_status"] == "dirty"


def test_a_pull_whose_child_read_was_refused_reads_the_observation_again(two_desktops, tmp_path):
    """Round 2 item 12: the child-change cursor could pass an observation
    whose children were never read."""
    cloud, obs_id, _image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    cloud.inventory_limits = (0, 0)

    _pull(cloud.client(), full=True)

    assert _row("observations", obs_id)["synced_at"] is None, "read again by the next pull"


def test_a_measurement_kept_only_in_the_cloud_never_asks_for_its_photo(monkeypatch):
    """Round 2 item 13: the photo check came before the keep check, so a
    kept-in-cloud measurement of a missing photo scheduled download retries."""
    from utils.cloud_sync_impl import child_reconcile

    notes = []

    class _Ctx:
        observation_id = 1
        obs_cloud_id = "c-1"
        photos = {"p-1": {"id": "p-1", "image_type": "microscope"}}
        live_photo_ids = {"p-1"}
        media_missing = False

        def note(self, message):
            notes.append(message)

    monkeypatch.setattr(state, "kept_cloud_ids", lambda cursor, cloud_id, kind: {"m-1"})
    monkeypatch.setattr(child_reconcile, "_is_spore_measurement_source_image", lambda photo: True)
    monkeypatch.setattr(child_reconcile, "_local_photo_id_for_cloud", lambda obs, cloud: None)
    context = _Ctx()

    child_reconcile._insert_cloud_measurement(context, {"id": "m-1", "image_id": "p-1"}, (0, 0),
                                              tombstoned=set(), materialize=True)

    assert context.media_missing is False and not notes


def test_no_recompute_is_offered_without_spore_measurements(two_desktops, tmp_path):
    """Round 2 item 11: a recompute offered for non-spore measurements
    rolled back the whole Apply (no statistics source)."""
    cloud, obs_id, image_id, measurement_id, obs_cloud_id = _linked_full(tmp_path)
    conn = get_connection()
    try:
        conn.execute("UPDATE spore_measurements SET measurement_type = 'hyphae' WHERE id = ?", (measurement_id,))
        conn.execute("UPDATE observations SET spore_statistics = 'old' WHERE id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    for row in cloud.rows("spore_measurements"):
        cloud.edit_elsewhere("spore_measurements", row["id"], measurement_type="hyphae")
    _review(obs_id, ["spore_statistics"])

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)

    statistics = detail.get("derived_statistics") or {}
    assert statistics.get("status") != "recompute_from_measurements"


def test_a_measurement_kept_only_in_the_cloud_is_no_recompute_source(two_desktops, tmp_path):
    """Round 2 item 12: a spore measurement kept only in the cloud is never
    downloaded, so it cannot be what a local recompute counts from."""
    cloud, obs_id, image_id, measurement_id, obs_cloud_id = _linked_full(tmp_path)
    conn = get_connection()
    try:
        conn.execute("UPDATE spore_measurements SET measurement_type = 'hyphae' WHERE id = ?", (measurement_id,))
        conn.commit()
    finally:
        conn.close()
    for row in cloud.rows("spore_measurements"):
        cloud.edit_elsewhere("spore_measurements", row["id"], measurement_type="hyphae")
    template = cloud.rows("spore_measurements")[0]
    extra = cloud.insert_legacy_row(
        "spore_measurements", **{k: v for k, v in template.items() if k not in ("id", "sync_key", "desktop_id",
                                                                                 "row_version", "user_id")},
    )
    cloud.edit_elsewhere("spore_measurements", extra["id"], measurement_type="spore", length_um=9.5)
    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    specs = [spec for spec in cloud_sync.choice_specs(detail)
             if spec["kind"] == "measurement" and str(spec.get("cloud_id") or "") == str(extra["id"])]
    assert specs, "the cloud-only measurement is offered"
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "keep_cloud"} for spec in specs]})
    conn = get_connection()
    try:
        conn.execute("UPDATE observations SET spore_statistics = 'old' WHERE id = ?", (obs_id,))
        conn.commit()
    finally:
        conn.close()
    _review(obs_id, ["spore_statistics"])

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)

    statistics = detail.get("derived_statistics") or {}
    assert statistics.get("status") != "recompute_from_measurements"


def test_apply_ends_the_review_of_a_linked_photo_the_cloud_no_longer_holds(two_desktops, tmp_path):
    """Round 1 item 10: the review is recorded under the photo's cloud key,
    the dialog offered the row under its local key, so Apply could not end
    it."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    second = _image(obs_id, tmp_path, image_type="field", name="second.jpg")
    assert _push(cloud.client())["errors"] == []
    second_cloud = str(_row("images", second)["cloud_id"])
    cloud.tables["observation_images"] = [row for row in cloud.tables["observation_images"]
                                          if str(row["id"]) != second_cloud]
    # The reconciler's review of the vanished row, under its cloud key.
    _review(obs_id, [f"photo:{second_cloud}"])

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    [spec] = [spec for spec in cloud_sync.choice_specs(detail)
              if spec["kind"] == "image" and int(spec.get("local_id") or 0) == second]
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "keep_local"}]})

    assert f"photo:{second_cloud}" not in _reviews(obs_id)
    assert _row("images", second)["cloud_id"] is None, "the stale link ended with the user's decision"
    assert second in cloud_sync.kept_only_on_this_device()[0]
    _push(cloud.client())
    assert not _reviews(obs_id), "not reviewed again"


def test_a_linked_photo_whose_cloud_row_moved_is_kept_never_uploaded_again(two_desktops, tmp_path):
    """Owner decision 2026-12-22 (3): "upload" for a linked photo whose cloud
    row moved to another observation keeps it only on this device; its
    ``sync_key`` (the moved row's) is never sent in a new create."""
    cloud, obs_id, image_id, _m, obs_cloud_id = _linked_full(tmp_path)
    second = _image(obs_id, tmp_path, image_type="field", name="second.jpg")
    assert _push(cloud.client())["errors"] == []
    second_cloud = str(_row("images", second)["cloud_id"])
    cloud.tables["observation_images"] = [row for row in cloud.tables["observation_images"]
                                          if str(row["id"]) != second_cloud]
    _review(obs_id, [f"photo:{second_cloud}"])
    photos_before = len(cloud.tables["observation_images"])

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    [spec] = [spec for spec in cloud_sync.choice_specs(detail)
              if spec["kind"] == "image" and int(spec.get("local_id") or 0) == second]
    cloud_sync.apply_resolution(obs_id, {"baseline": detail["plan_baseline"],
                                         "items": [{**spec, "choice": "upload"}]})

    assert _row("images", second)["cloud_id"] is None
    assert second in cloud_sync.kept_only_on_this_device()[0]
    _push(cloud.client())
    assert len(cloud.tables["observation_images"]) == photos_before, "never uploaded again"
    assert not _reviews(obs_id)


def test_a_settle_resend_without_an_answer_stops_only_its_observation(two_desktops, tmp_path, monkeypatch):
    """Round 2 item 9: a second unanswered write escaped settle_child_ops and
    stopped the whole push."""
    from utils.cloud_sync_impl import reconcile_child
    from utils.cloud_sync_impl.sync_writer import WriteNoAnswerError

    records = [{"op": "patch", "kind": "photo", "unit_key": "photo:1"},
               {"op": "patch", "kind": "photo", "unit_key": "photo:2"}]
    seen = []

    def settle(client, kind, unit, **kwargs):
        seen.append(unit)
        raise WriteNoAnswerError("no answer")

    monkeypatch.setattr(reconcile_child.state, "observation_child_ops", lambda cursor, obs: records)
    monkeypatch.setattr(reconcile_child, "settle_outstanding", settle)
    monkeypatch.setattr(reconcile_child, "baselines_of_kind", lambda kind, obs: {})

    held, stopped = reconcile_child.settle_child_ops(object(), 1, "c-1")

    assert seen == ["photo:1"], "the observation's other records wait"
    assert held and "no answer" in held[0]
    assert stopped, "and nothing else of the observation goes in this sync"


def test_a_same_size_replacement_of_a_photo_file_is_a_media_change():
    """Round 2 item 7: the preparation comparison dropped ``mtime_ns``, so a
    file replaced by one of the same size read as unchanged."""
    import json

    from utils.cloud_sync_impl import media_signature

    def _signature(mtime_ns):
        path = {"path": "/p/a.jpg", "exists": True, "size": 1000, "mtime_ns": mtime_ns}
        return json.dumps({"images": [{"id": 1, "filepath": path, "original_filepath": path}],
                           "measurements": []})

    assert media_signature._local_media_signatures_match(_signature(1), _signature(1))
    assert not media_signature._local_media_signatures_match(_signature(1), _signature(2))
