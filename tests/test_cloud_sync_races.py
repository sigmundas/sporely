"""Package B4: the race harness for the sync-integrity plan (2026-12-14).

The races of ``docs/plans/active/2026-12-14-sync-integrity-audit.md`` §9 B4,
on the interleaving fake of ``test_cloud_sync_interleavings``: lost
responses, partial execution and retry, an unlink or account reset during a
POST, media skipped before the sync started, rate suppression, mixed
local-only and cloud-only edits, and local saves during a pull, plus the
acknowledgement example of the D0 contract §7.3.

As in ``test_cloud_sync_interleavings``, every race has a *safety* test (the
moment right after the race: nothing either user saved is overwritten, and
the desktop edit is still held, in the cloud or locally and pending) and a
*convergence* test (``..._converges``: ordinary syncs until quiet, then both
sides hold the edits that should survive, and the row is synced). A test that
fails on today's code is ``xfail(strict=True)`` with the plan finding in its
reason; the fix's PR removes the marker. Each xfail was run with
``--runxfail`` and fails at its invariant assertion, not in setup.

The faults target today's requests: the observation write is the PATCH
(``OBS_WRITE``) and the baseline read is a single-row GET. B2 (PATCH with
``return=representation``) and D3 (``save_observation``) change those
requests, so their PRs retarget the faults here before removing markers; a
strict xfail whose setup fails after such a change would otherwise stay
silently xfailed. "Pending" is ``_pending``: today ``sync_status='dirty'``,
extended by B2 to its separate child-pending state.

The fake has no identity, location or save RPC semantics: the location and
name units travel in the observation PATCH here, and the server's taxon rate
guard (a suppressed UPDATE, D0 §3.1) is not modelled; rate suppression here
is the HTTP 429 path. Fake-cloud tests are not evidence of database
guarantees (plan amendment 8); those are D1's pgTAP tests on the isolated
Supabase stack.
"""
from __future__ import annotations

import time
import types

import pytest

from database.models import ImageDB, reset_cloud_sync_state
from utils import cloud_sync
from tests.test_cloud_sync_interleavings import (
    EVERY_ATTEMPT,
    InterleavingCloud,
    _baseline,
    _cloud,
    _converged,
    _desktop_edit,
    _desktop_edit_held,
    _linked,
    _pull,
    _push_with,
    _sync_until_quiet,
)
from tests.test_sync_key_child_identity import (
    _image,
    _observation,
    _push,
    _row,
    two_desktops,  # noqa: F401  (fixture)
)

Unavailable = cloud_sync.CloudTemporarilyUnavailableError
OBS_WRITE = ("PATCH", "observations")  # D3 retargets this to the save RPC
NEW_SIGN_IN = "2f6a0c1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"  # the account signed in after a reset


@pytest.fixture(autouse=True)
def retry_sleeps(monkeypatch) -> list[float]:
    """The client's Retry-After waits, recorded instead of slept."""
    slept: list[float] = []
    # Only cloud_sync's own ``time`` is replaced; the process keeps time.sleep.
    shim = types.SimpleNamespace(**{name: getattr(time, name) for name in dir(time) if not name.startswith("__")})
    shim.sleep = slept.append
    monkeypatch.setattr(cloud_sync, "time", shim)
    return slept


def _conflicts(result: dict) -> list[int]:
    return [entry["local_id"] for entry in cloud_sync.summarize_sync_issues(result["errors"])["conflicts"]]


def _has_conflict(cloud, obs_id: int, obs_cloud_id: str) -> bool:
    return bool(cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)["has_manual_conflicts"])


def _pending(obs_id: int) -> bool:
    """The observation still has work to send (B2 adds child-pending)."""
    return _row("observations", obs_id)["sync_status"] == "dirty"


def _cloud_image_notes(cloud) -> list:
    return [row.get("notes") for row in cloud.rows("observation_images")]


def _sync_now_until_quiet(client, *, rounds: int = 3) -> None:
    """Profile & Cloud "Sync now" (media included), then one full pull."""
    for _ in range(rounds):
        _push(client, images=True)
        _pull_media(client, full=False)
    _pull_media(client, full=True)


def _pull_media(client, *, full: bool) -> dict:
    """The pull as Sync now runs it: media changes count (no downloads here)."""
    return cloud_sync.pull_all(
        client,
        remote_obs=client.list_remote_observations(),
        sync_calibrations=False,
        materialize_remote_images=False,
        sync_images=True,
        full_pull=full,
    )


def _linked_with_image(tmp_path) -> tuple[InterleavingCloud, int, int, str]:
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    image_id = _image(obs_id, tmp_path)
    assert _push(cloud.client())["errors"] == []
    assert _cloud_image_notes(cloud) == [None]
    assert _row("observations", obs_id)["sync_status"] == "synced"
    return cloud, obs_id, image_id, obs_cloud_id


# ── 1. Lost responses ─────────────────────────────────────────────────────────

def _lost_patch(cloud, client) -> None:
    """The desktop PATCH lands every time; every answer is lost."""
    cloud.lose_response(*OBS_WRITE, times=EVERY_ATTEMPT)
    with pytest.raises(Unavailable):
        _push(client, images=False)
    assert cloud.fired == [f"lost {' '.join(OBS_WRITE)}"] * EVERY_ATTEMPT


def test_a_lost_patch_answer_keeps_the_edit_pending_and_unacknowledged(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")

    _lost_patch(cloud, client)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "desktop note", "precondition: the PATCH landed"
    row = _row("observations", obs_id)
    assert row["notes"] == "desktop note"
    assert _pending(obs_id), "a write with no answer is not acknowledged"
    assert _baseline(obs_cloud_id).get("notes") == "first note", "no baseline without evidence (I1)"


def test_a_lost_patch_answer_converges(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    _lost_patch(cloud, client)

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note")


@pytest.mark.xfail(strict=True, reason="audit I6, D0 §7.2: no attempt record for a lost answer; "
                                       "the retry PATCH has no precondition (D1)")
def test_a_web_revert_after_a_lost_patch_answer_is_never_overwritten(two_desktops):
    """The desktop note landed; the web user then saved the first note back.
    The desktop cannot tell that from "never landed" without the answer.
    The web save is the later edit, so the next sync must not overwrite it
    (D0 §7.3 makes it a cloud-only change against the acknowledged note)."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    _lost_patch(cloud, client)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="first note")

    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "first note", (
        "the retry sent the desktop note over the web user's later save"
    )


@pytest.mark.xfail(strict=True, reason="audit I6, D0 §7.2: no attempt record for a lost answer; "
                                       "the retry PATCH has no precondition (D1)")
def test_a_web_revert_after_a_lost_patch_answer_converges(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    _lost_patch(cloud, client)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="first note")

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="first note")


def test_a_web_edit_after_a_lost_patch_answer_is_never_overwritten(two_desktops):
    """Today the desktop reports a conflict and keeps its note; with an
    acknowledgement (D0 §7.3) it applies the later web note instead."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    _lost_patch(cloud, client)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")

    result = _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "web note"
    local_notes = _row("observations", obs_id)["notes"]
    assert (local_notes == "desktop note" and _conflicts(result) == [obs_id]) or local_notes == "web note"


@pytest.mark.xfail(strict=True, reason="audit I6, D0 §7.2: without the acknowledgement a later web "
                                       "edit reads as two-sided and needs a manual decision")
def test_a_web_edit_after_a_lost_patch_answer_converges(two_desktops):
    """The web edit came after the desktop note landed, so it is a
    cloud-only change against the acknowledged note (D0 §7.3)."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    _lost_patch(cloud, client)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="web note")


def _web_edit_between_transport_attempts():
    """The first PATCH lands and its answer is lost; the web saves another
    field before the client's own transport retry resends the PATCH."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.lose_response(*OBS_WRITE, times=1)
    cloud.at("after", *OBS_WRITE, lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))
    _push(client, images=False)
    assert cloud.fired == [f"after {' '.join(OBS_WRITE)}", f"lost {' '.join(OBS_WRITE)}"]
    return cloud, client, obs_id, obs_cloud_id


@pytest.mark.xfail(strict=True, reason="audit D1, I6: the transport retry resends the whole PATCH "
                                       "with no precondition")
def test_a_web_edit_between_transport_retries_is_never_overwritten(two_desktops):
    cloud, _client, obs_id, obs_cloud_id = _web_edit_between_transport_attempts()

    assert _cloud(cloud, obs_cloud_id)["habitat"] == "web habitat", (
        "the retried PATCH sent the stale habitat over the web edit"
    )
    assert _desktop_edit_held(cloud, obs_id, obs_cloud_id, "notes", "desktop note")


@pytest.mark.xfail(strict=True, reason="audit D1, I6: the transport retry resends the whole PATCH "
                                       "with no precondition")
def test_a_web_edit_between_transport_retries_converges(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _web_edit_between_transport_attempts()

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note", habitat="web habitat")


# ── 2. Partial execution and retry ────────────────────────────────────────────

def _fail_image_patch(cloud, fault: str) -> None:
    if fault == "429":
        cloud.rate_limit("PATCH", "observation_images", times=EVERY_ATTEMPT)
    else:
        cloud.answer("PATCH", "observation_images", 503, {"message": "service unavailable"},
                     times=EVERY_ATTEMPT)


def _observation_patch_then_failed_image_patch(tmp_path, fault: str):
    cloud, obs_id, image_id, obs_cloud_id = _linked_with_image(tmp_path)
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    ImageDB.update_image(image_id, notes="desktop image note")
    _fail_image_patch(cloud, fault)
    try:
        _push(client)  # Sync now; today the outage aborts the sync
    except Unavailable:
        pass
    assert cloud.fired == [f"{fault} PATCH observation_images"] * EVERY_ATTEMPT
    assert _cloud(cloud, obs_cloud_id)["notes"] == "desktop note", "precondition: the first write landed"
    return cloud, client, obs_id, image_id, obs_cloud_id


@pytest.mark.parametrize("fault", ["503", "429"])
@pytest.mark.xfail(strict=True, reason="audit D3, I6: the synced stamp lands before the image write; "
                                       "a failed image PATCH leaves its edit stamped synced")
def test_a_failed_image_write_after_the_observation_patch_keeps_the_image_edit(two_desktops, tmp_path, fault):
    cloud, _client, obs_id, image_id, _obs_cloud_id = _observation_patch_then_failed_image_patch(tmp_path, fault)

    assert _row("images", image_id)["notes"] == "desktop image note"
    assert (
        _cloud_image_notes(cloud) == ["desktop image note"]
        or _pending(obs_id)
    ), "the image edit is neither in the cloud nor pending"


@pytest.mark.parametrize("fault", ["503", "429"])
@pytest.mark.xfail(strict=True, reason="audit D3, I6: the synced stamp lands before the image write; "
                                       "a failed image PATCH leaves its edit stamped synced")
def test_a_failed_image_write_after_the_observation_patch_converges(two_desktops, tmp_path, fault):
    cloud, client, obs_id, image_id, obs_cloud_id = _observation_patch_then_failed_image_patch(tmp_path, fault)

    _sync_now_until_quiet(client)

    assert _cloud_image_notes(cloud) == ["desktop image note"]
    assert _row("images", image_id)["notes"] == "desktop image note"
    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note")


def _patch_then_failed_read_back():
    """Today's push reads the row back for its baseline. B2's
    ``return=representation`` removes that read; its PR moves this fault to
    the PATCH answer (D0 §7.4)."""
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    remote_rows = client.list_remote_observations()  # the sync's own read
    # The single-row read after the PATCH (the post-push baseline read) fails.
    cloud.answer("GET", "observations", 503, {"message": "service unavailable"},
                 times=EVERY_ATTEMPT, match="?id=eq.")
    with pytest.raises(Unavailable):
        _push_with(client, remote_rows)
    assert cloud.fired == ["503 GET observations"] * EVERY_ATTEMPT
    return cloud, client, obs_id, obs_cloud_id


def test_a_failed_read_back_after_the_patch_keeps_the_edit_and_the_old_baseline(two_desktops):
    cloud, _client, obs_id, obs_cloud_id = _patch_then_failed_read_back()

    assert _desktop_edit_held(cloud, obs_id, obs_cloud_id, "notes", "desktop note")
    assert _baseline(obs_cloud_id).get("notes") == "first note", "no baseline without evidence (I1)"


def test_a_failed_read_back_after_the_patch_converges(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _patch_then_failed_read_back()

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note")


# ── 3. Unlink or account reset during a POST ──────────────────────────────────

def _post_with(hook) -> tuple[InterleavingCloud, int]:
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note")
    cloud.at("after", "POST", "observations", hook)
    _push(cloud.client(), images=False)
    assert cloud.fired == ["after POST observations"]
    assert len(cloud.rows("observations")) == 1, "precondition: the POST landed"
    return cloud, obs_id


def _sign_in_as_other_account(cloud):
    """The binding check ``sync_all`` runs first, then the new account's client."""
    client = cloud.client(NEW_SIGN_IN)
    try:
        cloud_sync.ensure_database_linked_to_cloud_user(client)
    except cloud_sync.AccountMismatchError:
        pytest.fail("after the reset the database still looks bound to the old account")
    return client


def _other_account_holds(cloud, obs_id: int) -> None:
    other_rows = [row for row in cloud.tables["observations"] if row["user_id"] == NEW_SIGN_IN]
    assert [row["notes"] for row in other_rows] == ["first note"], "the new account has the observation"
    row = _row("observations", obs_id)
    assert row["cloud_id"] == str(other_rows[0]["id"]), "linked to the new account's row"
    assert row["sync_status"] == "synced"
    assert [r["notes"] for r in cloud.rows("observations")] == ["first note"], "the old row is untouched"


def test_an_account_reset_after_the_post_moves_the_observation_to_the_new_account(two_desktops):
    """Bound: the serialized order (reset after the POST answer) converges."""
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note")
    assert _push(cloud.client(), images=False)["errors"] == []
    reset_cloud_sync_state()

    _sync_until_quiet(_sign_in_as_other_account(cloud))

    _other_account_holds(cloud, obs_id)


@pytest.mark.xfail(strict=True, reason="audit B2 link installation: no link generation guards "
                                       "the POST answer; it puts the old account's link back")
def test_an_account_reset_during_the_post_never_puts_the_old_link_back(two_desktops):
    _unused, obs_id = _post_with(reset_cloud_sync_state)

    row = _row("observations", obs_id)
    assert row["cloud_id"] is None, "the POST answer re-linked a row the reset unlinked"
    assert row["sync_status"] == "dirty", "the reset left the row to be synced again"


@pytest.mark.xfail(strict=True, reason="audit B2 link installation: no link generation guards "
                                       "the POST answer; it puts the old account's link back")
def test_an_account_reset_during_the_post_converges(two_desktops):
    cloud, obs_id = _post_with(reset_cloud_sync_state)

    _sync_until_quiet(_sign_in_as_other_account(cloud))

    _other_account_holds(cloud, obs_id)


def _post_with_unlink() -> tuple[InterleavingCloud, int]:
    cloud = InterleavingCloud()
    obs_id = _observation(notes="first note")
    cloud.at("after", "POST", "observations", lambda: cloud_sync.unlink_local_observation_from_cloud(obs_id))
    _push(cloud.client(), images=False)
    assert cloud.fired == ["after POST observations"]
    assert len(cloud.rows("observations")) == 1, "precondition: the POST landed"
    return cloud, obs_id


@pytest.mark.xfail(strict=True, reason="audit B2 link installation: no link generation guards "
                                       "the POST answer; it re-links an unlinked row")
def test_an_unlink_during_the_post_never_puts_the_link_back(two_desktops):
    _unused, obs_id = _post_with_unlink()

    row = _row("observations", obs_id)
    assert row["cloud_id"] is None, "the POST answer re-linked a row the user unlinked"
    assert row["sync_status"] is None


def test_an_unlink_during_the_post_converges_like_an_unlink_after_it(two_desktops):
    """Unlinking keeps the row's ``sync_key``, so in the serialized order the
    next full pull pairs the cloud row with it again (checked 2026-12-14).
    The race must end the same way, with one cloud row. Today this passes
    trivially, because the POST answer already re-linked the row; it
    becomes a real check once B2 guards link installation."""
    cloud, obs_id = _post_with_unlink()

    _sync_until_quiet(cloud.client())

    [remote] = cloud.rows("observations")
    row = _row("observations", obs_id)
    assert row["cloud_id"] == str(remote["id"])
    assert row["sync_status"] == "synced"


# ── 4. Media skipped before the sync started ──────────────────────────────────
# The Observations-tab refresh pushes with ``sync_images=False``; a pull
# with ``sync_images=False`` is how Download from Cloud and the refresh pull.
# Neither sends image edits, so an image edit made before they started must
# stay pending for the next Sync now.

@pytest.mark.xfail(strict=True, reason="audit S4, B2: acknowledgement advances over skipped media; "
                                       "the refresh push stamps synced over an image edit")
def test_an_image_edit_skipped_by_a_refresh_push_stays_pending(two_desktops, tmp_path):
    cloud, obs_id, image_id, _obs_cloud_id = _linked_with_image(tmp_path)
    ImageDB.update_image(image_id, notes="desktop image note")

    _push(cloud.client(), images=False)

    assert _cloud_image_notes(cloud) == [None], "precondition: the refresh does not send images"
    assert _row("images", image_id)["notes"] == "desktop image note"
    assert _pending(obs_id), "the skipped image edit was stamped synced"


@pytest.mark.xfail(strict=True, reason="audit S4, B2: acknowledgement advances over skipped media; "
                                       "the refresh push stamps synced over an image edit")
def test_an_image_edit_skipped_by_a_refresh_push_converges(two_desktops, tmp_path):
    cloud, obs_id, image_id, obs_cloud_id = _linked_with_image(tmp_path)
    ImageDB.update_image(image_id, notes="desktop image note")
    _push(cloud.client(), images=False)

    _sync_now_until_quiet(cloud.client())

    assert _cloud_image_notes(cloud) == ["desktop image note"], "no later Sync now sends the image edit"
    _converged(cloud, obs_id, obs_cloud_id, notes="first note")


def test_an_image_edit_beside_no_cloud_change_survives_a_media_skipping_pull(two_desktops, tmp_path):
    """Bound: with nothing to merge, the pull leaves the row pending."""
    cloud, obs_id, image_id, _obs_cloud_id = _linked_with_image(tmp_path)
    ImageDB.update_image(image_id, notes="desktop image note")

    _pull(cloud.client(), full=False)
    assert _pending(obs_id)
    _push(cloud.client(), images=True)

    assert _cloud_image_notes(cloud) == ["desktop image note"]


@pytest.mark.xfail(strict=True, reason="audit S4: the pull's merge branch ignores local media "
                                       "changes when sync_images=False and stamps synced")
def test_an_image_edit_beside_a_cloud_change_survives_a_media_skipping_pull(two_desktops, tmp_path):
    cloud, obs_id, image_id, obs_cloud_id = _linked_with_image(tmp_path)
    ImageDB.update_image(image_id, notes="desktop image note")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")

    _pull(cloud.client(), full=False)

    row = _row("observations", obs_id)
    assert row["habitat"] == "web habitat", "precondition: the pull merged the cloud change"
    assert _row("images", image_id)["notes"] == "desktop image note"
    assert _pending(obs_id), "the skipped image edit was stamped synced"


@pytest.mark.xfail(strict=True, reason="audit S4: the pull's merge branch ignores local media "
                                       "changes when sync_images=False and stamps synced")
def test_an_image_edit_beside_a_cloud_change_after_a_media_skipping_pull_converges(two_desktops, tmp_path):
    cloud, obs_id, image_id, obs_cloud_id = _linked_with_image(tmp_path)
    ImageDB.update_image(image_id, notes="desktop image note")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")
    _pull(cloud.client(), full=False)

    _sync_now_until_quiet(cloud.client())

    assert _cloud_image_notes(cloud) == ["desktop image note"], "no later Sync now sends the image edit"
    _converged(cloud, obs_id, obs_cloud_id, habitat="web habitat")


# ── 5. Rate suppression (HTTP 429 with Retry-After) ──────────────────────────

def _rate_limited_patch(cloud, client, retry_sleeps) -> None:
    cloud.rate_limit(*OBS_WRITE, retry_after="7", times=EVERY_ATTEMPT)
    with pytest.raises(Unavailable):
        _push(client, images=False)
    assert cloud.fired == ["429 PATCH observations"] * EVERY_ATTEMPT
    assert retry_sleeps == [7.0] * (EVERY_ATTEMPT - 1), "each retry waited Retry-After"


def test_a_rate_limited_patch_keeps_the_edit_pending(two_desktops, retry_sleeps):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")

    _rate_limited_patch(cloud, client, retry_sleeps)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "first note", "a refused write is not applied"
    assert _row("observations", obs_id)["notes"] == "desktop note"
    assert _pending(obs_id)
    assert _baseline(obs_cloud_id).get("notes") == "first note"


def test_a_rate_limited_patch_converges(two_desktops, retry_sleeps):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    _rate_limited_patch(cloud, client, retry_sleeps)

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note")


@pytest.mark.parametrize(("retry_after", "waited"), [("7", 7.0), ("600", 60.0)])
def test_a_single_429_is_absorbed_within_the_sync(two_desktops, retry_sleeps, retry_after, waited):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.rate_limit(*OBS_WRITE, retry_after=retry_after, times=1)

    assert _push(client, images=False)["errors"] == []

    assert cloud.fired == ["429 PATCH observations"]
    assert retry_sleeps == [waited], "Retry-After is honoured, bounded to 60 s"
    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note")


# ── 6. Mixed local-only and cloud-only edits ──────────────────────────────────

def test_mixed_local_only_and_cloud_only_edits_never_overwrite_each_other(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")

    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["habitat"] == "web habitat"
    assert _desktop_edit_held(cloud, obs_id, obs_cloud_id, "notes", "desktop note")


def test_mixed_local_only_and_cloud_only_edits_converge(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note", habitat="web habitat")


def test_a_local_observation_edit_beside_a_cloud_image_edit_converges(two_desktops, tmp_path):
    cloud, obs_id, image_id, obs_cloud_id = _linked_with_image(tmp_path)
    _desktop_edit(obs_id, notes="desktop note")
    [cloud_image] = cloud.rows("observation_images")
    cloud.edit_elsewhere("observation_images", cloud_image["id"], notes="web image note")

    _sync_until_quiet(cloud.client())

    assert _cloud_image_notes(cloud) == ["web image note"]
    assert _row("images", image_id)["notes"] == "web image note"
    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note")


# ── 7. Local saves during a pull ──────────────────────────────────────────────
# The hook runs on the pull's child-row read, after the pull has read the
# local row and before it applies the cloud fields and stamps the status.

def _pull_with_desktop_save(**values):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")
    cloud.at("after", "GET", "observation_images", lambda: _desktop_edit(obs_id, **values))
    _pull(client, full=False)
    assert cloud.fired == ["after GET observation_images"]
    return cloud, client, obs_id, obs_cloud_id


@pytest.mark.xfail(strict=True, reason="audit S1 (D3 in the pull): the pull stamps synced over a "
                                       "local save made after its read")
def test_a_desktop_save_during_the_pull_is_still_pushed(two_desktops):
    """B2 may apply the cloud habitat now or skip the apply and take it on
    the next sync; either way the desktop save stays pending."""
    cloud, _client, obs_id, obs_cloud_id = _pull_with_desktop_save(notes="desktop note")

    assert _row("observations", obs_id)["habitat"] in {"web habitat", "first habitat"}
    assert _cloud(cloud, obs_cloud_id)["habitat"] == "web habitat"
    assert _desktop_edit_held(cloud, obs_id, obs_cloud_id, "notes", "desktop note"), (
        "the save was stamped synced without being pushed"
    )


@pytest.mark.xfail(strict=True, reason="audit S1 (D3 in the pull): the pull stamps synced over a "
                                       "local save made after its read")
def test_a_desktop_save_during_the_pull_converges(two_desktops):
    cloud, client, obs_id, obs_cloud_id = _pull_with_desktop_save(notes="desktop note")

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note", habitat="web habitat")


@pytest.mark.xfail(strict=True, reason="audit D3, S1: the pull's field apply is an unconditional "
                                       "local write over a save made after its read")
def test_a_desktop_save_to_the_field_the_pull_applies_is_never_overwritten(two_desktops):
    cloud, _client, obs_id, obs_cloud_id = _pull_with_desktop_save(habitat="desktop habitat")

    assert _row("observations", obs_id)["habitat"] == "desktop habitat", (
        "the pull wrote the cloud habitat over the desktop save"
    )
    assert _cloud(cloud, obs_cloud_id)["habitat"] == "web habitat"


@pytest.mark.xfail(strict=True, reason="audit D3, S1: the pull's field apply is an unconditional "
                                       "local write over a save made after its read")
def test_a_desktop_save_to_the_field_the_pull_applies_ends_as_a_conflict(two_desktops):
    """Both users changed the habitat: the quiet end state is a reported
    conflict that keeps both values (I4), never a silent choice (D0 §7.3,
    ``apply_remote`` with a changed local unit)."""
    cloud, client, obs_id, obs_cloud_id = _pull_with_desktop_save(habitat="desktop habitat")

    _sync_until_quiet(client)
    result = _push(client, images=False)

    assert _row("observations", obs_id)["habitat"] == "desktop habitat"
    assert _cloud(cloud, obs_cloud_id)["habitat"] == "web habitat"
    assert _conflicts(result) == [obs_id], "the sync reports the conflict for review"
    assert _has_conflict(cloud, obs_id, obs_cloud_id)


# ── 8. The acknowledgement example (D0 contract §7.3) ────────────────────────
# At generation s the desktop sends B; the server accepts it; the user
# meanwhile edits the same unit to C. Result: cloud B, baseline B, local C,
# the row still pending, and no conflict reported. Then the next sync sends C.
# B2 adds ``synced_edit_seq == s < edit_seq``; that column does not exist yet,
# so these tests check its observable half (the row stays pending).

_UNITS = {
    "notes": ({"notes": "notes B"}, {"notes": "notes C"}),
    "location": (
        {"gps_latitude": 60.30, "gps_longitude": 10.40},
        {"gps_latitude": 60.50, "gps_longitude": 10.60},
    ),
    # Only the latitude moves again: the unit is still B+C as a whole, never
    # the acknowledged longitude beside a field-by-field latitude (§7.1).
    "latitude only": (
        {"gps_latitude": 60.30, "gps_longitude": 10.40},
        {"gps_latitude": 60.50, "gps_longitude": 10.40},
    ),
    # The name half of the identity bundle; the fake has no identity RPC.
    "name": ({"genus": "Amanita", "species": "muscaria"}, {"genus": "Russula", "species": "emetica"}),
}


def _acknowledged_then_edited(unit: str):
    sent, later = _UNITS[unit]
    cloud, obs_id, obs_cloud_id = _linked(notes="notes A", gps_latitude=60.10, gps_longitude=10.20)
    client = cloud.client()
    _desktop_edit(obs_id, **sent)
    cloud.at("after", *OBS_WRITE, lambda: _desktop_edit(obs_id, **later))
    result = _push(client, images=False)
    assert cloud.fired == [f"after {' '.join(OBS_WRITE)}"]
    return cloud, client, obs_id, obs_cloud_id, result, sent, later


@pytest.mark.parametrize("unit", list(_UNITS))
@pytest.mark.xfail(strict=True, reason="audit D3: the synced stamp has no edit generation, so the "
                                       "later edit is acknowledged with the earlier one")
def test_an_edit_after_an_accepted_push_stays_pending_without_a_conflict(two_desktops, unit):
    cloud, _client, obs_id, obs_cloud_id, result, sent, later = _acknowledged_then_edited(unit)

    remote, row, baseline = _cloud(cloud, obs_cloud_id), _row("observations", obs_id), _baseline(obs_cloud_id)
    for field in sent:
        assert remote[field] == sent[field], f"cloud {field}"
        assert baseline.get(field) == sent[field], f"baseline {field}"
        assert row[field] == later[field], f"local {field}"
    assert _conflicts(result) == []
    assert not _has_conflict(cloud, obs_id, obs_cloud_id), "the agreed value is not a conflict"
    assert _pending(obs_id), "the later edit was acknowledged without being sent"


@pytest.mark.parametrize("unit", list(_UNITS))
@pytest.mark.xfail(strict=True, reason="audit D3: the synced stamp has no edit generation, so the "
                                       "later edit is acknowledged with the earlier one")
def test_an_edit_after_an_accepted_push_converges(two_desktops, unit):
    cloud, client, obs_id, obs_cloud_id, _result, _sent, later = _acknowledged_then_edited(unit)

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, **later)
