"""Deterministic interleavings for the sync-integrity audit (2026-12-14).

Each test drives the real client, ``push_all``, ``pull_all``,
``finalize_sync_candidates`` and SQLite against the shared fake cloud of
``test_sync_key_child_identity``. A concurrent edit (web or desktop UI) is
injected at one named request boundary of the sync, never by timing: the
fake runs a one-shot hook immediately before or after answering the first
request that matches. No sleep, no thread.

Tests marked ``xfail(strict=True)`` reproduce a defect recorded in
``docs/plans/active/2026-12-14-sync-integrity-audit.md``; each assertion
states the invariant the sync should keep. When the fix lands the test
passes, strict xfail fails, and the marker is removed in the fix's PR.

Each race has two kinds of test. A *safety* test checks the moment right
after the race: nothing either user saved is overwritten, and the desktop
edit is still held (in the cloud, or locally and still dirty or flagged).
A refusal that keeps both edits passes it, as a conditional write may
refuse. A *convergence* test (``..._converges``) then runs ordinary syncs
until they are quiet and checks that both sides hold both edits.
"""
from __future__ import annotations

import copy
import json
from urllib.parse import parse_qsl, unquote, urlsplit

import pytest
import requests

from database.models import ObservationDB
from utils import cloud_sync
from tests.test_sync_key_child_identity import (
    _FakeResponse,
    ChildCloud,
    _create_full,
    _observation,
    _push,
    _row,
    _set,
    two_desktops,  # noqa: F401  (fixture)
)


EVERY_ATTEMPT = cloud_sync._SUPABASE_REQUEST_MAX_ATTEMPTS
"""``times=`` for a fault that outlasts the client's transient retries, so
the sync itself sees it (``CloudTemporarilyUnavailableError``)."""


class InterleavingCloud(ChildCloud):
    """The shared fake cloud with one-shot hooks at request boundaries.

    ``at(when, method, table, hook)`` runs ``hook()`` once, ``when`` is
    ``"before"`` (the request has not reached the table) or ``"after"`` (the
    request is processed, its answer not yet returned; a filter that matched
    no row applied nothing), for the first request with that method on that
    table.

    Faults (package B4) answer the next ``times`` requests with that method
    on that table, and ``match`` narrows them by URL substring. Each counts
    the client's transient retries as separate requests, so ``times=1`` is
    absorbed by the client and ``times=EVERY_ATTEMPT`` reaches the sync:

    - ``lose_response``: the request is processed, then the client gets a
      transport error instead of the answer (a lost response);
    - ``answer``: the request is not applied and gets the given answer
      (a refusal or an outage partway through a sync);
    - ``rate_limit``: ``answer`` with HTTP 429 and ``Retry-After``.

    ``fired`` lists hooks and faults in the order they happened.
    """

    def __init__(self):
        super().__init__()
        self._hooks: list[tuple[str, str, str, object]] = []
        self._faults: list[dict] = []
        self.fired: list[str] = []

    def at(self, when: str, method: str, table: str, hook) -> None:
        self._hooks.append((when, method.upper(), table, hook))

    def lose_response(self, method: str, table: str, *, times: int = 1, match: str = "",
                      error: Exception | None = None) -> None:
        self._faults.append({
            "kind": "lost", "method": method.upper(), "table": table, "times": times,
            "match": match, "error": error or requests.ConnectionError("answer lost after the request landed"),
        })

    def answer(self, method: str, table: str, status: int, body=None, *, headers: dict | None = None,
               times: int = 1, match: str = "") -> None:
        self._faults.append({
            "kind": "answer", "method": method.upper(), "table": table, "times": times,
            "match": match, "status": status, "body": body, "headers": dict(headers or {}),
        })

    def rate_limit(self, method: str, table: str, *, retry_after: str = "7", times: int = 1,
                   match: str = "") -> None:
        self.answer(method, table, 429, {"code": "429", "message": "rate limit exceeded"},
                    headers={"Retry-After": retry_after}, times=times, match=match)

    def _take_fault(self, method: str, table: str, url: str) -> dict | None:
        for fault in self._faults:
            if (fault["method"], fault["table"]) == (method.upper(), table) and fault["match"] in url:
                fault["times"] -= 1
                if fault["times"] <= 0:
                    self._faults.remove(fault)
                return fault
        return None

    def _fire(self, when: str, method: str, table: str) -> None:
        for entry in list(self._hooks):
            if entry[:3] == (when, method.upper(), table):
                self._hooks.remove(entry)
                self.fired.append(f"{when} {method.upper()} {table}")
                entry[3]()
                return

    def handle(self, method: str, url: str, *, headers: dict, payload):
        table = url.split("/rest/v1/", 1)[-1].split("?", 1)[0].split("/", 1)[0]
        fault = self._take_fault(method, table, url)
        self._fire("before", method, table)
        if fault is not None and fault["kind"] == "answer":
            self.fired.append(f"{fault['status']} {method.upper()} {table}")
            parts = urlsplit(url)
            self.requests.append({
                "method": method.upper(), "table": table,
                "path": unquote(parts.path.split("/rest/v1/", 1)[-1]),
                "params": parse_qsl(parts.query, keep_blank_values=True),
                "headers": dict(headers), "payload": copy.deepcopy(payload), "answered": fault["status"],
            })
            return _FakeResponse(fault["status"], fault["body"], fault["headers"])
        response = super().handle(method, url, headers=headers, payload=payload)
        self._fire("after", method, table)
        if fault is not None:
            self.fired.append(f"lost {method.upper()} {table}")
            raise fault["error"]
        return response


def _linked(**values) -> tuple[InterleavingCloud, int, str]:
    cloud = InterleavingCloud()
    obs_id = _observation(**values)
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    assert _row("observations", obs_id)["sync_status"] == "synced"
    return cloud, obs_id, obs_cloud_id


def _cloud(cloud: ChildCloud, obs_cloud_id: str) -> dict:
    [row] = [r for r in cloud.rows("observations") if str(r["id"]) == obs_cloud_id]
    return row


def _baseline(obs_cloud_id: str) -> dict:
    raw = cloud_sync._load_cloud_observation_snapshot(obs_cloud_id) or "{}"
    return json.loads(raw).get("observation") or {}


def _pull(client, *, full: bool = True) -> dict:
    return cloud_sync.pull_all(
        client,
        remote_obs=client.list_remote_observations(),
        sync_calibrations=False,
        materialize_remote_images=False,
        sync_images=False,
        full_pull=full,
    )


def _push_with(client, remote_rows: list[dict]) -> dict:
    """``push_all`` with the remote list the caller read (the sync's own read)."""
    return cloud_sync.push_all(
        client,
        sync_images=False,
        prepare_images_cb=None,
        remote_obs=remote_rows,
        sync_calibrations=False,
        full_pull=False,
        verify_stamped_measurements=False,
    )


def _desktop_edit(obs_id: int, **values) -> None:
    """An edit through the desktop's own writer, as the UI makes it."""
    ObservationDB.update_observation(obs_id, **values)


def _desktop_edit_held(cloud, obs_id: int, obs_cloud_id: str, field: str, value) -> bool:
    """The desktop edit is in the cloud, or still waiting locally to be sent."""
    row = _row("observations", obs_id)
    if row[field] != value:
        return False
    return _cloud(cloud, obs_cloud_id)[field] == value or row["sync_status"] == "dirty"


def _sync_until_quiet(client, *, rounds: int = 3) -> None:
    """Ordinary syncs (push, then fast pull), then one full pull."""
    for _ in range(rounds):
        _push(client, images=False)
        _pull(client, full=False)
    _pull(client, full=True)


def _converged(cloud, obs_id: int, obs_cloud_id: str, **expected) -> None:
    row = _row("observations", obs_id)
    remote = _cloud(cloud, obs_cloud_id)
    baseline = _baseline(obs_cloud_id)
    for field, value in expected.items():
        assert remote[field] == value, f"cloud {field}: {remote[field]!r}"
        assert row[field] == value, f"desktop {field}: {row[field]!r}"
        # A stale baseline would read the next one-sided edit as two-sided.
        assert baseline.get(field) == value, f"baseline {field}: {baseline.get(field)!r}"
    assert row["sync_status"] == "synced", "both sides agree, so nothing is left to send"


# ── A. Concurrent cloud edit around an ordinary push ─────────────────────────

@pytest.mark.xfail(strict=True, reason="audit D1: the observation PATCH has no precondition")
def test_a_web_edit_between_the_sync_read_and_the_patch_is_never_overwritten(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    remote_rows = client.list_remote_observations()  # the sync's read
    # The web saves another field after that read, before the desktop PATCH.
    cloud.at("before", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))

    _push_with(client, remote_rows)

    assert cloud.fired == ["before PATCH observations"]
    assert _cloud(cloud, obs_cloud_id)["habitat"] == "web habitat", (
        "the desktop PATCH sent its stale habitat over the web edit"
    )
    assert _desktop_edit_held(cloud, obs_id, obs_cloud_id, "notes", "desktop note")


@pytest.mark.xfail(strict=True, reason="audit D1: the observation PATCH has no precondition")
def test_a_web_edit_between_the_sync_read_and_the_patch_converges(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    remote_rows = client.list_remote_observations()
    cloud.at("before", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))
    _push_with(client, remote_rows)

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note", habitat="web habitat")


@pytest.mark.xfail(strict=True, reason="audit D2: the post-push snapshot is a fresh read")
def test_a_web_edit_between_the_patch_and_the_snapshot_still_reaches_the_desktop(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    # The web saves another field right after the desktop PATCH lands, before
    # the push reads the row back for its baseline.
    cloud.at("after", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))
    assert _push(client, images=False)["errors"] == []
    assert cloud.fired == ["after PATCH observations"]

    _pull(client)

    assert _row("observations", obs_id)["habitat"] == "web habitat", (
        "the baseline recorded the web edit as already seen; the pull skipped it"
    )


@pytest.mark.xfail(strict=True, reason="audit D2: fast pull prunes the row by synced_at")
def test_a_web_edit_between_the_patch_and_the_synced_stamp_reaches_the_desktop_on_a_fast_pull(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.at("after", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))
    assert _push(client, images=False)["errors"] == []

    # Ordinary Sync now: the incremental pull compares cloud updated_at with
    # the local synced_at, which the push stamped after the web edit.
    _pull(client, full=False)

    assert _row("observations", obs_id)["habitat"] == "web habitat", (
        "the web edit predates synced_at, so the fast pull never looked at the row"
    )


@pytest.mark.xfail(strict=True, reason="audit D2: an unseen web edit becomes a local change")
def test_a_web_edit_baked_into_the_baseline_is_not_pushed_over_later(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.at("after", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))
    assert _push(client, images=False)["errors"] == []

    # A later, unrelated desktop edit sends the row again.
    _desktop_edit(obs_id, notes="second desktop note")
    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["habitat"] == "web habitat", (
        "the stale local habitat read as a local change against the advanced baseline"
    )
    assert _desktop_edit_held(cloud, obs_id, obs_cloud_id, "notes", "second desktop note")


@pytest.mark.xfail(strict=True, reason="audit D2: an unseen web edit becomes a local change")
def test_a_web_edit_between_the_patch_and_the_snapshot_converges(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.at("after", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat="web habitat",
    ))
    assert _push(client, images=False)["errors"] == []
    _desktop_edit(obs_id, notes="second desktop note")

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="second desktop note", habitat="web habitat")


# ── B. Concurrent desktop edit during a push ─────────────────────────────────

def test_a_desktop_edit_made_while_the_push_runs_is_still_pushed(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    # The user saves the observation again while its PATCH is in flight (the
    # push read the row before this edit).
    cloud.at("after", "PATCH", "observations", lambda: _desktop_edit(obs_id, habitat="desktop habitat"))
    _push(client, images=False)
    assert cloud.fired == ["after PATCH observations"]
    row = _row("observations", obs_id)
    assert row["habitat"] == "desktop habitat"

    _push(client, images=False)

    row = _row("observations", obs_id)
    assert row["sync_status"] == "dirty" or _cloud(cloud, obs_cloud_id)["habitat"] == "desktop habitat", (
        "the edit was stamped synced without being pushed and no later sync sends it"
    )


def test_a_desktop_edit_made_while_the_push_runs_converges(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.at("after", "PATCH", "observations", lambda: _desktop_edit(obs_id, habitat="desktop habitat"))
    _push(client, images=False)

    _sync_until_quiet(client)

    _converged(cloud, obs_id, obs_cloud_id, notes="desktop note", habitat="desktop habitat")


def test_a_desktop_edit_made_while_the_push_runs_is_not_overwritten_by_a_later_pull(two_desktops):
    """Bound: nothing is overwritten by a later pull.

    B2 settles a push only when the row's revision did not move during it
    (audit §9 B2, D0 §7.0): this push's result is not committed, so the
    baseline keeps the first note and the web's later note is a two-sided
    change until D3 acknowledges by unit. The owner accepted that pre-D3
    spurious review; no edit is lost.
    """
    cloud, obs_id, obs_cloud_id = _linked(notes="first note", habitat="first habitat")
    client = cloud.client()
    _desktop_edit(obs_id, notes="desktop note")
    cloud.at("after", "PATCH", "observations", lambda: _desktop_edit(obs_id, habitat="desktop habitat"))
    _push(client, images=False)
    assert _baseline(obs_cloud_id).get("notes") == "first note", "the stale result was not committed"

    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    _pull(client)

    row = _row("observations", obs_id)
    assert row["habitat"] == "desktop habitat"
    assert row["notes"] == "desktop note", "the web note never overwrites the desktop note"
    assert _cloud(cloud, obs_cloud_id)["notes"] == "web note"
    assert row["sync_status"] == "dirty", "the unpushed local habitat and the review keep it pending"
    assert cloud_sync._observation_under_review(obs_id)


# ── C. Location bundle: altitude/accuracy on the pull's change check ──────────

def _linked_with_location() -> tuple[InterleavingCloud, int, str]:
    cloud, obs_id, obs_cloud_id = _linked(gps_latitude=60.10, gps_longitude=10.20)
    # The phone recorded altitude and accuracy; the desktop baselines them.
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_altitude=120.0, gps_accuracy=8.0)
    _pull(cloud.client())
    baseline = _baseline(obs_cloud_id)
    assert baseline.get("gps_altitude") == 120.0, baseline
    return cloud, obs_id, obs_cloud_id


def test_a_cloud_altitude_change_beside_a_desktop_move_stays_a_bundle_conflict(two_desktops):
    """D4, fixed in #115: the pull's change check sees altitude and accuracy."""
    cloud, obs_id, obs_cloud_id = _linked_with_location()
    client = cloud.client()
    _desktop_edit(obs_id, gps_latitude=60.50, gps_longitude=10.60)
    cloud.edit_elsewhere("observations", int(obs_cloud_id), gps_altitude=480.0, gps_accuracy=3.0)
    # Before any pull the conflict review classifies the bundle as a conflict.
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    assert detail["has_manual_conflicts"], "precondition: the bundle conflicts"

    _pull(client)

    assert _baseline(obs_cloud_id).get("gps_altitude") == 120.0, (
        "the pull stored the cloud altitude as seen over the pending bundle conflict"
    )
    assert cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)["has_manual_conflicts"]


# ── D. finalize_sync_candidates: a non-reviewable two-sided field ─────────────

def test_an_unreviewable_conflict_is_never_pushed_over_after_finalize(two_desktops):
    """D5 (fixed in #113, where its regression test now lives): even
    before the fix the next push gate re-blocked the row and overwrote
    nothing."""
    cloud, obs_id, obs_cloud_id = _linked(habitat="first habitat", habitat_host_genus="Betula")
    _set("observations", obs_id, habitat_host_genus="Alnus", sync_status="dirty")
    cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), habitat_host_genus="Picea", habitat="web habitat",
    )
    cloud_sync._record_observation_review(obs_id)
    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])

    result = _push(cloud.client(), images=False)

    assert _cloud(cloud, obs_cloud_id)["habitat_host_genus"] == "Picea"
    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], result["errors"]


@pytest.mark.xfail(strict=True, reason="audit D6: no resolution mechanism outside the dialog list")
def test_every_blocking_field_conflict_can_be_resolved_in_the_dialog(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(habitat_host_genus="Betula")
    _set("observations", obs_id, habitat_host_genus="Alnus", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat_host_genus="Picea")

    result = _push(cloud.client(), images=False)
    issues = cloud_sync.summarize_sync_issues(result["errors"])
    assert [entry["local_id"] for entry in issues["conflicts"]] == [obs_id], "the gate blocks it"

    detail = cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)
    assert "habitat_host_genus" in [row["field"] for row in detail["field_rows"]], (
        "the push blocks on a field the conflict dialog cannot show or resolve"
    )


# ── D8. An automatic plan beside an undecided, already-baselined image ──────

def _image_baseline_notes(obs_cloud_id: str) -> list:
    raw = cloud_sync._load_cloud_observation_snapshot(obs_cloud_id) or "{}"
    return [row.get("notes") for row in json.loads(raw).get("images") or []]


def _linked_image_conflict(tmp_path) -> tuple[ChildCloud, int, int, str]:
    """A linked observation whose baselined image notes changed on both
    sides, beside a cloud-only habitat edit the automatic plan can take.
    The same on main and on #113 (checked 2026-12-14)."""
    cloud = ChildCloud()
    obs_id, image_id, _measurement_id = _create_full(tmp_path, image_type="field")
    assert _push(cloud.client())["errors"] == []
    obs_cloud_id = str(_row("observations", obs_id)["cloud_id"])
    assert _image_baseline_notes(obs_cloud_id) == [None]
    _set("images", image_id, notes="desktop image note")
    _set("observations", obs_id, sync_status="dirty")
    cloud.edit_elsewhere("observation_images", int(_row("images", image_id)["cloud_id"]), notes="web image note")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), habitat="web habitat")
    assert cloud_sync.get_conflict_detail(cloud.client(), obs_id, obs_cloud_id)["has_manual_conflicts"]
    cloud_sync._record_observation_review(obs_id)
    return cloud, obs_id, image_id, obs_cloud_id


@pytest.mark.xfail(strict=True, reason="audit D8: the plan baselines a baselined, undecided image")
def test_an_automatic_plan_never_baselines_an_undecided_image_conflict(two_desktops, tmp_path):
    cloud, obs_id, _image_id, obs_cloud_id = _linked_image_conflict(tmp_path)

    cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}])

    assert _image_baseline_notes(obs_cloud_id) == [None], (
        "the plan recorded the web image note as seen while the image conflict is undecided"
    )
    row = _row("observations", obs_id)
    assert row["sync_status"] == "dirty", "stamped synced over an undecided image conflict"


def test_an_undecided_image_conflict_is_still_not_pushed_over_after_finalize(two_desktops, tmp_path):
    """D8's consequence is bounded today: the dialog still lists the
    conflict and a later desktop edit does not overwrite the web note."""
    cloud, obs_id, image_id, obs_cloud_id = _linked_image_conflict(tmp_path)
    manual, _errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": obs_id, "cloud_id": obs_cloud_id}],
    )
    assert [c["local_id"] for c in manual] == [obs_id]

    _desktop_edit(obs_id, notes="later desktop edit")
    _push(cloud.client())

    assert [r["notes"] for r in cloud.rows("observation_images")] == ["web image note"]
    assert _row("images", image_id)["notes"] == "desktop image note"


# ── E. Explicit conflict resolution ──────────────────────────────────────────

@pytest.mark.xfail(strict=True, reason="audit D2: the plan's final read is unconditional")
def test_a_web_edit_to_the_chosen_field_after_the_plan_patch_is_not_overwritten_later(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    # The web saves the same field again right after the plan's PATCH lands.
    cloud.at("after", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), notes="second web note",
    ))

    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "derived_statistics": "unchanged",
        "items": [{"kind": "field", "field": "notes", "choice": "local"}],
    })
    assert cloud.fired == ["after PATCH observations"]
    _desktop_edit(obs_id, habitat="desktop habitat")
    _push(client, images=False)

    assert _cloud(cloud, obs_cloud_id)["notes"] == "second web note", (
        "the plan baselined the later web note, so the desktop note read as a local change"
    )
    assert _desktop_edit_held(cloud, obs_id, obs_cloud_id, "habitat", "desktop habitat")


@pytest.mark.xfail(strict=True, reason="audit D2: the plan's final read is unconditional")
def test_a_web_edit_to_the_chosen_field_after_the_plan_patch_converges(two_desktops):
    cloud, obs_id, obs_cloud_id = _linked(notes="first note")
    client = cloud.client()
    _set("observations", obs_id, notes="desktop note", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web note")
    detail = cloud_sync.get_conflict_detail(client, obs_id, obs_cloud_id)
    cloud.at("after", "PATCH", "observations", lambda: cloud.edit_elsewhere(
        "observations", int(obs_cloud_id), notes="second web note",
    ))
    cloud_sync.resolve_conflict_plan(client, obs_id, cloud_id=obs_cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "derived_statistics": "unchanged",
        "items": [{"kind": "field", "field": "notes", "choice": "local"}],
    })
    _desktop_edit(obs_id, habitat="desktop habitat")

    _sync_until_quiet(client)

    # The later web note is a cloud-only change against the chosen value.
    _converged(cloud, obs_id, obs_cloud_id, notes="second web note", habitat="desktop habitat")
