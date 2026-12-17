"""A resolution that narrows the audience saves the visibility before media.

Owner decision 2026-12-17 (sync-integrity audit, D3 stage 2 Codex challenge
finding 2): the one executor ran media first, so Keep local could upload a
photo while the cloud row still had the old, wider audience, and leave it
there when the field save then failed. A resolution that sends a strictly
narrower visibility now saves it first, alone and versioned at the
resolution's read (``narrow_resolution_visibility``); media runs only once
it landed, then one save carries the other fields. A widening keeps the
order media -> save.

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


def test_the_narrowing_lands_before_any_media_then_one_save_carries_the_rest(two_desktops, tmp_path):
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    read_version = _cloud(cloud, obs_cloud_id)["row_version"]

    result = _keep_local(client, obs_id, obs_cloud_id)

    assert result["settled"], result
    saves = [event for event in events if event[0] == "save"]
    assert saves[0] == ("save", {"visibility": "private"}), events
    first_media = events.index(_media_events(events)[0])
    assert events.index(saves[0]) < first_media, f"the narrowing landed before the media: {events}"
    assert len(saves) == 2 and "visibility" not in saves[1][1] and saves[1][1].get("notes") == "desktop note"
    assert events.index(saves[1]) > first_media, "the other fields follow the media"
    calls = [c["params"] for c in cloud.saves.calls if c["rpc"] == "save_observation"]
    assert calls[0]["p_expected_row_version"] == read_version, "versioned at the resolution's read"
    assert calls[1]["p_expected_row_version"] == read_version + 1, "the rest at the narrowing's row"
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


def _web_edit_first(cloud, obs_cloud_id):
    cloud.at("before", "POST", "rpc/save_observation", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))


@pytest.mark.parametrize(("fault", "raised"), [
    ("conflict", cloud_sync.ResolutionConflictError),
    ("quota", None),
    ("taxon_rate", cloud_sync.CloudSyncError),
    ("save_budget", cloud_sync.SavePaused),
    ("outage", cloud_sync.CloudTemporarilyUnavailableError),
])
def test_a_narrowing_that_does_not_land_writes_no_media(two_desktops, tmp_path, monkeypatch, fault, raised):
    """The narrowing save is refused, conflicts, is rate limited or gets no
    answer: the resolution stops before its media step. The photo is not
    uploaded, the wider audience exposes nothing new, the review stays."""
    monkeypatch.setattr(observation_save_push, "_sleep_between_deliveries", lambda delivery: None)
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    {"conflict": lambda: _web_edit_first(cloud, obs_cloud_id), "quota": lambda: _quota(cloud),
     "taxon_rate": lambda: _taxon_rate(cloud), "save_budget": lambda: _budget(cloud),
     "outage": lambda: _outage(cloud)}[fault]()

    if raised is None:
        result = _keep_local(client, obs_id, obs_cloud_id)
        assert result.get("blocked"), result
    else:
        with pytest.raises(raised):
            _keep_local(client, obs_id, obs_cloud_id)

    assert [event for event in events if event[0] == "save"][0] == ("save", {"visibility": "private"})
    assert all(event == ("save", {"visibility": "private"}) for event in events if event[0] == "save"), (
        "only the narrowing was attempted"
    )
    _nothing_exposed(cloud, obs_cloud_id, events)
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "public"
    local = _row("observations", obs_id)
    assert (local["sharing_scope"], local["notes"]) == ("private", "desktop note"), "the local choice is kept"
    assert under_review(local)
    outstanding = cloud_sync.load_outstanding_save_attempt(obs_id)
    if fault in {"taxon_rate", "save_budget", "outage"}:
        assert outstanding is not None, "the attempt waits (429) or is settled by the next sync"
    else:
        assert outstanding is None


def test_a_lost_narrowing_answer_writes_no_media_and_the_next_sync_settles_it(two_desktops, tmp_path, monkeypatch):
    """Restart window: the narrowing landed but its answer was lost. No media
    goes out; the next sync settles the attempt (never resent), and the
    reopened resolution uploads the photo without a second narrowing."""
    monkeypatch.setattr(observation_save_push, "_sleep_between_deliveries", lambda delivery: None)
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    cloud.lose_response("POST", "rpc/save_observation", times=observation_save_push.MAX_DELIVERIES)

    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _keep_local(client, obs_id, obs_cloud_id)

    assert _media_events(events) == []
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "private", "the narrowing itself landed"
    with pytest.raises(cloud_sync.CloudSyncError, match="still being settled"):
        _keep_local(client, obs_id, obs_cloud_id)
    assert _media_events(events) == [], "an outstanding narrowing holds the media"

    _push(client, images=False)  # settles the attempt
    settles = [c for c in cloud.saves.calls if c["rpc"] == "settle_save_attempt"]
    assert len(settles) == 1
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None
    assert under_review(_row("observations", obs_id)), "the notes conflict is still the user's"
    narrowings = len([e for e in events if e == ("save", {"visibility": "private"})])

    result = _keep_local(client, obs_id, obs_cloud_id)

    assert result["settled"], result
    assert len([e for e in events if e == ("save", {"visibility": "private"})]) == narrowings, (
        "the landed narrowing is not sent again"
    )
    assert len(cloud.rows("observation_images")) == 1
    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "desktop note")
    assert not under_review(_row("observations", obs_id))


def test_a_media_failure_after_the_narrowing_keeps_the_audience_narrow(two_desktops, tmp_path):
    """Restart window: the narrowing landed, then the photo upload failed.
    The cloud stays private, the review stays open; the retry uploads the
    photo and saves the rest without narrowing again."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    cloud.timeout_on_media_put = "before"

    with pytest.raises(cloud_sync.CloudSyncError):
        _keep_local(client, obs_id, obs_cloud_id)

    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "web note")
    assert under_review(_row("observations", obs_id))
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None

    result = _keep_local(client, obs_id, obs_cloud_id)

    assert result["settled"], result
    assert [e for e in events if e[0] == "save"].count(("save", {"visibility": "private"})) == 1
    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "desktop note")
    assert len(cloud.rows("observation_images")) == 1
    assert not under_review(_row("observations", obs_id))


def test_a_widening_keeps_media_before_the_one_save(two_desktops, tmp_path):
    """private -> public exposes nothing new while the media runs under the
    narrower audience: the order stays media -> one save."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(
        tmp_path, local_scope="public", cloud_scope="private",
    )

    result = _keep_local(client, obs_id, obs_cloud_id)

    assert result["settled"], result
    saves = [event for event in events if event[0] == "save"]
    assert len(saves) == 1 and saves[0][1].get("visibility") == "public"
    assert events.index(_media_events(events)[0]) < events.index(saves[0])
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "public"


def test_keep_cloud_narrows_nothing(two_desktops, tmp_path):
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)

    result = cloud_sync.resolve_conflict(client, obs_id, "keep_cloud", cloud_id=obs_cloud_id)

    assert result["settled"], result
    assert [event for event in events if event[0] == "save"] == []
    assert _row("observations", obs_id)["sharing_scope"] == "public"


def test_a_plan_that_narrows_saves_the_visibility_before_its_photo(two_desktops, tmp_path):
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

    assert result["plan_applied"] and result["settled"], result
    saves = [event for event in events if event[0] == "save"]
    assert saves[0] == ("save", {"visibility": "private"}), events
    assert events.index(saves[0]) < events.index(_media_events(events)[0]), events
    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "desktop note")
    assert len(cloud.rows("observation_images")) == 1


def test_a_plan_whose_narrowing_conflicts_writes_no_media(two_desktops, tmp_path):
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    [image] = [row for row in _local_images(obs_id) if not row.get("cloud_id")]
    _web_edit_first(cloud, obs_cloud_id)

    with pytest.raises(cloud_sync.ResolutionConflictError):
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
            "baseline": detail["plan_baseline"],
            "items": [
                {"kind": "field", "field": "notes", "choice": "local"},
                {"kind": "field", "field": "visibility", "choice": "local"},
                {"kind": "image", "local_id": int(image["id"]), "choice": "upload"},
            ],
        }, prepare_images_cb=_prepare_all)

    _nothing_exposed(cloud, obs_cloud_id, events)
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "public"
    assert under_review(_row("observations", obs_id))


def _local_images(obs_id: int) -> list[dict]:
    from database.models import ImageDB

    return [dict(row) for row in ImageDB.get_images_for_observation(obs_id)]


def test_a_refused_identity_in_a_resolution_saves_the_rest_with_a_fresh_guard(two_desktops, tmp_path, monkeypatch):
    """The shared resolution checks (``_resolution_state``) moved out of
    ``save_resolution``: its refused-identity round still re-reads the guard
    and sends the reduced save (D0 §4.3)."""
    cloud, client, obs_id, obs_cloud_id, _events = _public_conflict_with_a_new_photo(tmp_path)
    rounds: list[bool] = []

    def fake_send(_client, guard, _local, _remote, _classification, *, withhold_identity=False, **_kwargs):
        rounds.append(withhold_identity)
        assert guard.observation_id == obs_id
        return observation_save_push.SaveOutcome('acknowledged' if withhold_identity else 'refused')

    monkeypatch.setattr(observation_save_push, "send_save", fake_send)
    outcome = observation_save_push.save_resolution(
        client, obs_id, obs_cloud_id, _cloud(cloud, obs_cloud_id), {"notes": "local"},
    )

    assert rounds == [False, True] and outcome.status == "acknowledged"


# ── Regressions from the Codex challenge of this change (2026-12-17) ───────

def test_a_replayed_narrowing_after_a_web_widening_writes_no_media(two_desktops, tmp_path, monkeypatch):
    """Finding 1: the narrowing's first answer is lost and the web widens the
    audience before the resend; the replay proves the narrowing, but the
    current row is public again. No media follows; the user reopens."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    cloud.lose_response("POST", "rpc/save_observation", times=1)
    monkeypatch.setattr(observation_save_push, "_sleep_between_deliveries", lambda delivery: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), visibility="public",
    ))

    with pytest.raises(cloud_sync.ResolutionConflictError):
        _keep_local(client, obs_id, obs_cloud_id)

    assert _media_events(events) == []
    assert cloud.rows("observation_images") == []
    assert cloud_sync.load_outstanding_save_attempt(obs_id) is None, "the narrowing itself was consumed"
    assert under_review(_row("observations", obs_id))


def test_a_visibility_edit_during_the_resolution_read_refuses_it(two_desktops, tmp_path, monkeypatch):
    """Finding 4: the desktop narrows the audience while Keep local reads the
    cloud row. The resolution decided on the older row, so it is refused
    before any write."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(
        tmp_path, local_scope="public",
    )
    real = client.get_observation

    def read_while_the_user_edits(cloud_id):
        _desktop_edit(obs_id, sharing_scope="private")
        return real(cloud_id)

    monkeypatch.setattr(client, "get_observation", read_while_the_user_edits)
    with pytest.raises(cloud_sync.CloudSyncError, match="edited on this device"):
        _keep_local(client, obs_id, obs_cloud_id)

    assert events == [], "nothing was written"
    assert under_review(_row("observations", obs_id))


def _plan(client, obs_id, obs_cloud_id, *items):
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    [image] = [row for row in _local_images(obs_id) if not row.get("cloud_id")]
    return {
        "baseline": detail["plan_baseline"],
        "items": [*items, {"kind": "image", "local_id": int(image["id"]), "choice": "upload"}],
    }


def test_an_automatic_plan_never_restarts_a_stopped_narrowing_nor_uploads_beside_it(two_desktops, tmp_path):
    """Finding 3: the gate's automatic plan is no user decision. A narrowing
    that stopped for this edit is not restarted by it, and its photo waits."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    conn = cloud_sync.get_connection()
    try:
        marker = cloud_sync._narrowing_intent_marker(obs_id)
        cloud_sync.observation_sync_state.record_review(
            conn.cursor(), obs_id, ["visibility"],
            reasons=[cloud_sync.NARROWING_STOPPED, marker, "cloud_audience:public"],
        )
        conn.commit()
    finally:
        conn.close()
    plan = _plan(client, obs_id, obs_cloud_id,
                 {"kind": "field", "field": "visibility", "choice": "local", "automatic": True})

    with pytest.raises(cloud_sync.CloudSyncError, match="choose the visibility"):
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan,
                                         prepare_images_cb=_prepare_all)

    assert [e for e in events if e[0] == "save"] == [] and _media_events(events) == []
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "public"


def test_a_plan_that_leaves_a_narrower_visibility_undecided_uploads_nothing(two_desktops, tmp_path):
    """Finding 3 (second path): the cloud's audience changed to friends while
    this device chose private; a plan that does not decide the visibility
    would upload its photo under friends. It is refused before any write."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), visibility="friends")
    plan = _plan(client, obs_id, obs_cloud_id, {"kind": "field", "field": "notes", "choice": "local"})

    with pytest.raises(cloud_sync.CloudSyncError, match="choose the visibility"):
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan,
                                         prepare_images_cb=_prepare_all)

    assert _media_events(events) == []
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "friends"


def test_a_partial_plan_retry_accepts_its_own_narrowing(two_desktops, tmp_path):
    """Finding 7: the plan's narrowing landed, its photo upload failed; the
    retry with the partial result reads the narrowed audience as the plan's
    own effect, not as drift, and finishes without narrowing again."""
    cloud, client, obs_id, obs_cloud_id, events = _public_conflict_with_a_new_photo(tmp_path)
    plan = _plan(client, obs_id, obs_cloud_id,
                 {"kind": "field", "field": "notes", "choice": "local"},
                 {"kind": "field", "field": "visibility", "choice": "local"})
    cloud.timeout_on_media_put = "before"

    with pytest.raises(cloud_sync.PartialConflictPlanError) as failed:
        cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan=plan,
                                         prepare_images_cb=_prepare_all)
    assert _cloud(cloud, obs_cloud_id)["visibility"] == "private"

    result = cloud_sync.resolve_conflict_plan(
        client, obs_id, cloud_id=obs_cloud_id, plan=plan, prepare_images_cb=_prepare_all,
        prior_result=failed.value.partial_result,
    )

    assert result["plan_applied"] and result["settled"], result
    assert [e for e in events if e[0] == "save"].count(("save", {"visibility": "private"})) == 1
    row = _cloud(cloud, obs_cloud_id)
    assert (row["visibility"], row["notes"]) == ("private", "desktop note")
    assert len(cloud.rows("observation_images")) == 1
