"""A resolution that narrows the audience writes no media under the wider one.

Owner decision 2026-12-17 (sync-integrity audit, D3 stage 2 Codex challenge
finding 2): no photo or measurement of a resolution may reach the cloud
while the cloud row still has the old, wider audience. Since R4 a resolution
is a local rebase (``apply_resolution``) and the ordinary sync sends the
choices: the narrower local audience against the rebased baseline is the
privacy hold (``disclosure.privacy_hold``), so the child writes wait until
the save carrying the narrowing has landed. A narrowing that does not land
writes no media; the choice stays recorded and the row pending.

The real client, ``resolve_conflict`` and SQLite run against the
interleaving fake cloud (the D0 server double); these tests prove the
desktop's ordering, not any database guarantee.
"""
from __future__ import annotations

import pytest

from tests.sync_state_helpers import under_review
from tests.test_cloud_sync_interleavings import InterleavingCloud, _cloud, _desktop_edit
from tests.test_sync_key_child_identity import (
    _image,
    _observation,
    _prepare_all,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)
from utils import cloud_sync
from utils.cloud_sync_impl import observation_save_push

_QUOTA_BODY = {
    "code": "23514",
    "message": "Free Sporely accounts can keep up to 20 privacy slot observations.",
    "hint": "sporely_privacy_quota",
}


def _event_log(cloud: InterleavingCloud) -> list[tuple]:
    """Every save and every media write, in the order the client sent them
    (install before ``cloud.client()``: the media session binds then)."""
    events: list[tuple] = []
    handle, media = cloud.handle, cloud.media

    def logged_handle(method, url, **kwargs):
        if "/rest/v1/rpc/save_observation" in url:
            events.append(("save", dict((kwargs.get("payload") or {}).get("p_changes") or {})))
        elif method.upper() in {"POST", "PATCH"} and (
            "/rest/v1/observation_images" in url or "/rest/v1/spore_measurements" in url
        ):
            events.append(("media_row", method.upper()))
        return handle(method, url, **kwargs)

    def logged_media(method, url, **kwargs):
        if method.upper() == "PUT":
            events.append(("media_put", method.upper()))
        return media(method, url, **kwargs)

    cloud.handle = logged_handle
    cloud.media = logged_media
    return events


def _media_events(events) -> list[tuple]:
    return [event for event in events if event[0] in {"media_put", "media_row"}]


def _public_conflict_with_a_new_photo(tmp_path, *, local_scope="private", cloud_scope="public"):
    """A linked observation; this device adds a photo, changes the notes and
    the visibility; the web changes the notes. Reviewed, nothing pushed yet."""
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note", sharing_scope=cloud_scope)
    assert _push(cloud.client(), images=False)["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    assert _cloud(cloud, obs_cloud_id)["visibility"] == cloud_scope
    _image(obs_id, tmp_path, image_type="field", name="new.jpg")
    _desktop_edit(obs_id, notes="desktop note", sharing_scope=local_scope)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    cloud_sync._record_observation_review(obs_id)
    events = _event_log(cloud)
    return cloud, cloud.client(), obs_id, obs_cloud_id, events


def _keep_local(client, obs_id, obs_cloud_id):
    return cloud_sync.resolve_conflict(
        client, obs_id, "keep_local", cloud_id=obs_cloud_id, prepare_images_cb=_prepare_all,
    )


def _nothing_exposed(cloud, obs_cloud_id, events) -> None:
    assert _media_events(events) == [], "no media was written under the wider audience"
    assert cloud.objects == {} or all("new" not in key for key in cloud.objects), cloud.objects
    assert [row for row in cloud.rows("observation_images")] == [], "no photo row in the cloud"
    assert _cloud(cloud, obs_cloud_id)["notes"] == "web note", "nothing else was saved"




def test_the_narrowing_lands_before_any_media(two_desktops, tmp_path):
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    read_version = _cloud(cloud, obs_cloud_id)["row_version"]

    result = _keep_local(client, obs_id, obs_cloud_id)

    assert result["settled"], result
    saves = [event for event in events if event[0] == "save"]
    assert saves[0] == ("save", {"notes": "desktop note", "visibility": "private"}), events
    assert events.index(saves[0]) < events.index(_media_events(events)[0]), (
        f"the narrowing landed before the media: {events}")
    calls = [c["params"] for c in cloud.saves.calls if c["rpc"] == "save_observation"]
    assert calls[0]["p_expected_row_version"] == read_version, "sent at the version the sync read"
    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "desktop note")
    assert len(cloud.rows("observation_images")) == 1
    assert not under_review(_row("observations", obs_id))
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None


def _quota(cloud):
    cloud.answer("POST", "rpc/save_observation", 400, _QUOTA_BODY)


def _taxon_rate(cloud):
    cloud.answer("POST", "rpc/save_observation", 429,
                 {"status": "rate_limited", "reason": "taxon_rate", "retry_after_seconds": 7},
                 headers={"Retry-After": "7"})


def _budget(cloud):
    cloud.answer("POST", "rpc/save_observation", 429,
                 {"status": "rate_limited", "reason": "save_budget", "retry_after_seconds": 7},
                 headers={"Retry-After": "7"})


def _outage(cloud):
    # No answer to any delivery: the request never ran.
    cloud.answer("POST", "rpc/save_observation", 503, {}, times=observation_save_push.MAX_DELIVERIES)


def _lost(cloud):
    cloud.lose_response("POST", "rpc/save_observation", times=observation_save_push.MAX_DELIVERIES)


@pytest.mark.parametrize("fault", ["quota", "taxon_rate", "save_budget", "outage", "lost"])
def test_a_narrowing_that_does_not_land_writes_no_media(two_desktops, tmp_path, monkeypatch, fault):
    """The save carrying the narrowing is refused, rate limited, or gets no
    answer: no photo is uploaded while the cloud may still be wider. The
    user's choice is kept locally and the row stays pending."""
    monkeypatch.setattr(observation_save_push, "_sleep_between_deliveries", lambda delivery: None)
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    {"quota": lambda: _quota(cloud), "taxon_rate": lambda: _taxon_rate(cloud),
     "save_budget": lambda: _budget(cloud), "outage": lambda: _outage(cloud),
     "lost": lambda: _lost(cloud)}[fault]()

    try:
        result = _keep_local(client, obs_id, obs_cloud_id)
    except cloud_sync.CloudSyncError:
        result = {"settled": False}

    assert not result["settled"], result
    assert _media_events(events) == [], "no media was written while the narrowing had not landed"
    assert [row for row in cloud.rows("observation_images")] == [], "no photo row in the cloud"
    local = _row("observations", obs_id)
    assert (local["sharing_scope"], local["notes"]) == ("private", "desktop note"), "the local choice is kept"
    assert local["sync_status"] in {"dirty", "blocked"}, "the choice stays pending (or quota-blocked)"


def test_a_lost_narrowing_answer_is_settled_and_the_photo_follows(two_desktops, tmp_path, monkeypatch):
    """Restart window: the save landed but its answer was lost. No media goes
    out; the next sync settles the attempt (never resent) and then uploads
    the photo under the narrowed audience."""
    monkeypatch.setattr(observation_save_push, "_sleep_between_deliveries", lambda delivery: None)
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    _lost(cloud)

    try:
        _keep_local(client, obs_id, obs_cloud_id)
    except cloud_sync.CloudSyncError:
        pass

    assert _media_events(events) == []
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "private", "the save itself landed"
    _push(client)                                   # settles, then sends the photo
    _push(client)
    assert len([c for c in cloud.saves.calls if c["rpc"] == "settle_save_attempt"]) == 1
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None
    assert len(cloud.rows("observation_images")) == 1
    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "desktop note")
    assert not under_review(_row("observations", obs_id))


def test_keep_cloud_narrows_nothing(two_desktops, tmp_path):
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)

    cloud_sync.resolve_conflict(client, obs_id, "keep_cloud", cloud_id=obs_cloud_id)

    assert [event for event in events if event[0] == "save" and "visibility" in event[1]] == []
    assert _row("observations", obs_id)["sharing_scope"] == "public"


def test_a_plan_that_narrows_writes_no_photo_before_the_visibility(two_desktops, tmp_path):
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    [image] = [row for row in _local_images(obs_id) if not row.get("cloud_id")]
    plan = {
        "baseline": detail["plan_baseline"],
        "items": [
            {"kind": "field", "field": "notes", "choice": "local"},
            {"kind": "field", "field": "visibility", "choice": "local"},
            {"kind": "image", "local_id": int(image["id"]), "choice": "upload"},
        ],
    }

    result = cloud_sync.resolve_conflict_plan(
        client, obs_id, cloud_id=obs_cloud_id, plan=plan, prepare_images_cb=_prepare_all,
    )

    assert result["applied"] and result["settled"], result
    saves = [event for event in events if event[0] == "save"]
    assert saves[0][1].get("visibility") == "private", events
    assert events.index(saves[0]) < events.index(_media_events(events)[0]), events
    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "desktop note")
    assert len(cloud.rows("observation_images")) == 1


def test_a_cloud_change_after_the_comparison_writes_no_media_under_the_wider_audience(two_desktops, tmp_path):
    """The web changes the notes again after the comparison: the narrowing
    still goes first (its own unit), and the notes come back as a review."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    [image] = [row for row in _local_images(obs_id) if not row.get("cloud_id")]
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="second web note")

    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [
            {"kind": "field", "field": "notes", "choice": "local"},
            {"kind": "field", "field": "visibility", "choice": "local"},
            {"kind": "image", "local_id": int(image["id"]), "choice": "upload"},
        ],
    }, prepare_images_cb=_prepare_all)

    row = _cloud(cloud, obs_cloud_id)
    assert row["notes"] == "second web note", "the newer web value is never overwritten unseen"
    if _media_events(events):
        assert row["visibility"] == "private", "media only after the narrowing landed"
    assert under_review(_row("observations", obs_id)), "the notes are reviewed again"


def _local_images(obs_id: int) -> list[dict]:
    from database.models import ImageDB

    return [dict(row) for row in ImageDB.get_images_for_observation(obs_id)]
