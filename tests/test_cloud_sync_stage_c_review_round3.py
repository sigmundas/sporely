"""Stage C review round 3 — three follow-ups on the round-2 mechanisms.

Sync-integrity follow-ups (docs/plans/active/2026-09-25-sync-integrity-follow-ups.md).

1. **Rejected narrowing-while-blocked must fail closed.** The Case F
   privacy-while-blocked exception (round 2 item 2) must make a refused
   narrowing visible through the same sync-error machinery every other push
   failure uses, not just a log line, and must never leave a baseline
   recording the narrowing as if it had landed. Under D3 the narrowing is a
   versioned save of the visibility alone (``save_visibility_narrowing``,
   D0 §8), and a quota refusal *stops* it: the review shows the audience
   found and the same edit is never resent automatically.

2. **Narrowing must use fresh state.** The decision is based on `remote`, a
   snapshot fetched once, early in the sync cycle (`push_all`'s bulk
   `remote_lookup`). A concurrent write to the SAME `visibility` column
   between that fetch and the write must never be overwritten. Before D3 a
   PostgREST equality precondition guarded it; under D3 the save's expected
   `row_version` does, and its ``conflict`` answer stops the narrowing.

3. **Failed identity-clear read-back must fail closed for every failure
   shape.** The identity-clear read-back (round 2 item 3) already failed
   closed when the read-back explicitly showed the identity still
   attached. It did NOT fail closed when the read-back call itself raised
   (transport failure), nor when it returned a malformed/incomplete row
   (missing `selected_sporely_taxon_id` entirely) or `None` for a row that
   MUST exist (the RPC just ran against this exact `cloud_id` without
   raising) — those were treated as "nothing to enforce" and silently let
   the clear count as confirmed.
   D3 removed that read-back (deletion item 14: the save's RETURNING row
   proves the update), so the three shapes are now tested on the save's
   own answer: lost (transport failure), a row without its identity, and an
   ``updated`` answer without a row.

Uses the same harness as tests/test_cloud_sync_identity_clear.py and
tests/test_cloud_sync_no_baseline_identity_contradiction.py: a
`SporelyCloudClient` subclass whose PATCH/POST/RPC mutate one in-memory
cloud row, driving the real `sync_all`.
"""
from __future__ import annotations

import pytest

from database import models, schema
from database.models import SettingsDB
from utils import cloud_sync
from tests.sync_state_helpers import under_review

from tests.test_cloud_sync_identity_clear import (  # noqa: F401  reuse the harness
    _FakeCloud,
    _FakeConcept,
    _sync,
    _local,
    _edit_locally,
    _establish_proven_identity,
)
from tests.test_cloud_sync_no_baseline_identity_contradiction import (  # noqa: F401
    _seed_contradictory_observation,
)


@pytest.fixture
def env(tmp_path, monkeypatch):
    db_path = tmp_path / "sporely.db"
    monkeypatch.setattr(schema, "get_database_path", lambda: db_path)
    monkeypatch.setattr(schema, "get_reference_database_path", lambda: tmp_path / "ref.db")
    monkeypatch.setattr(schema, "get_bundled_reference_database_path", lambda: tmp_path / "bundled.db")
    monkeypatch.setattr(schema, "_migrate_reference_values", lambda *a, **k: None)
    monkeypatch.setattr(schema, "_migrate_reference_mounts_and_stains", lambda *a, **k: None)
    schema.init_database()

    def _fake_installed_concept(sporely_taxon_id):
        if int(sporely_taxon_id) == 83668:
            return _FakeConcept(release_id=1, scientific_name="Conocybe rugosa", rank="species")
        return None

    monkeypatch.setattr(cloud_sync, "_installed_taxon_concept", _fake_installed_concept)
    app_settings: dict = {}
    monkeypatch.setattr(cloud_sync, "get_app_settings", lambda: dict(app_settings))
    monkeypatch.setattr(cloud_sync, "update_app_settings", lambda values: app_settings.update(values))
    from utils import reference_cloud_sync
    monkeypatch.setattr(cloud_sync, "_push_summary_for_current_observation", lambda *a, **k: None)
    monkeypatch.setattr(cloud_sync, "_reconcile_missing_spore_summaries", lambda *a, **k: 0)
    monkeypatch.setattr(cloud_sync, "_reconcile_missing_spore_measurements", lambda *a, **k: 0)
    monkeypatch.setattr(
        reference_cloud_sync, "sync_reference_library",
        lambda _client, *, pull_only=False: reference_cloud_sync.ReferenceSyncResult(),
    )
    monkeypatch.setattr(cloud_sync, "push_calibrations", lambda *a, **k: {"pushed": 0, "total": 0, "errors": []})
    monkeypatch.setattr(cloud_sync, "pull_calibrations", lambda *a, **k: {"pulled": 0, "total": 0, "errors": []})
    monkeypatch.setattr(cloud_sync, "_backfill_missing_exif_on_cloud_images", lambda: None)
    return _FakeCloud()


@pytest.fixture
def make_identity_env(tmp_path, monkeypatch):
    """Factory version of tests/test_cloud_sync_identity_clear.py's `env`
    fixture: takes the desired `_FakeCloud` subclass INSTANCE (so each test
    can inject its own read-back failure behaviour) and returns
    `(cloud, local_id, cloud_id)` for one already-synced observation, ready
    for `_establish_proven_identity`.
    """
    db_path = tmp_path / "sporely.db"
    monkeypatch.setattr(schema, "get_database_path", lambda: db_path)
    monkeypatch.setattr(schema, "get_reference_database_path", lambda: tmp_path / "ref.db")
    monkeypatch.setattr(schema, "get_bundled_reference_database_path", lambda: tmp_path / "bundled.db")
    monkeypatch.setattr(schema, "_migrate_reference_values", lambda *a, **k: None)
    monkeypatch.setattr(schema, "_migrate_reference_mounts_and_stains", lambda *a, **k: None)
    schema.init_database()

    def _fake_installed_concept(sporely_taxon_id):
        if int(sporely_taxon_id) == 83668:
            return _FakeConcept(release_id=1, scientific_name="Conocybe rugosa", rank="species")
        return None

    monkeypatch.setattr(cloud_sync, "_installed_taxon_concept", _fake_installed_concept)
    app_settings: dict = {}
    monkeypatch.setattr(cloud_sync, "get_app_settings", lambda: dict(app_settings))
    monkeypatch.setattr(cloud_sync, "update_app_settings", lambda values: app_settings.update(values))
    from utils import reference_cloud_sync
    monkeypatch.setattr(cloud_sync, "_push_summary_for_current_observation", lambda *a, **k: None)
    monkeypatch.setattr(cloud_sync, "_reconcile_missing_spore_summaries", lambda *a, **k: 0)
    monkeypatch.setattr(cloud_sync, "_reconcile_missing_spore_measurements", lambda *a, **k: 0)
    monkeypatch.setattr(
        reference_cloud_sync, "sync_reference_library",
        lambda _client, *, pull_only=False: reference_cloud_sync.ReferenceSyncResult(),
    )
    monkeypatch.setattr(cloud_sync, "push_calibrations", lambda *a, **k: {"pushed": 0, "total": 0, "errors": []})
    monkeypatch.setattr(cloud_sync, "pull_calibrations", lambda *a, **k: {"pulled": 0, "total": 0, "errors": []})
    monkeypatch.setattr(cloud_sync, "_backfill_missing_exif_on_cloud_images", lambda: None)

    def _make(cloud):
        local_id = models.ObservationDB.create_observation(
            date="2026-09-20", genus="Conocybe", species="rugosa",
            notes="notes A", location="Location A", habitat="Habitat A",
        )
        _sync(cloud)
        obs = models.ObservationDB.get_observation(local_id)
        assert obs["cloud_id"] and obs["sync_status"] == "synced", obs
        return cloud, local_id, obs["cloud_id"]

    return _make


# ── Finding 1: rejected narrowing-while-blocked fails closed ────────────────


class _RejectingNarrowCloud(_FakeCloud):
    """Simulates the cloud refusing the visibility-only save with the privacy
    quota (``23514`` / ``sporely_privacy_quota``) while the observation is
    otherwise blocked for Case F review."""

    def __init__(self):
        super().__init__()
        self.narrowing_saves = 0
        self._save = self.save_observation_rpc
        self.save_observation_rpc = self._quota_save

    def _quota_save(self, request):
        from utils.cloud_sync_impl.errors import CloudWriteRejectedError

        if request.params().get("p_changes") == {"visibility": "private"}:
            self.narrowing_saves += 1
            raise CloudWriteRejectedError(
                'RPC save_observation: {"code":"23514","message":"Free Sporely accounts can keep up '
                'to 20 privacy slot observations."}',
                status_code=400, code="23514",
                message="Free Sporely accounts can keep up to 20 privacy slot observations.",
                hint="sporely_privacy_quota",
            )
        return self._save(request)


def _narrowing_review_reasons(local_id) -> list[str]:
    import json

    conn = schema.get_connection()
    try:
        rows = conn.execute(
            "SELECT reasons FROM observation_sync_reviews WHERE observation_id = ? AND unit = 'visibility'",
            (int(local_id),),
        ).fetchall()
    finally:
        conn.close()
    return [reason for (text,) in rows for reason in (json.loads(text) if text else [])]


def test_rejected_privacy_narrowing_while_blocked_stops(env):
    """A quota refusal stops the narrowing (D0 §8): visible through the
    sync-error machinery and the review, never a baseline, never resent for
    the same edit."""
    cloud = _RejectingNarrowCloud()
    local_id, cloud_id = _seed_contradictory_observation(cloud)
    cloud.rows[cloud_id]["visibility"] = "public"
    _sync(cloud)  # establishes the Case F blocked state
    assert under_review(_local(local_id))

    _edit_locally(local_id, sharing_scope="private")
    result = _sync(cloud)

    # The cloud never actually changed.
    assert cloud.rows[cloud_id]["visibility"] == "public"

    local = _local(local_id)
    assert local["sync_status"] == "dirty", "must stay dirty, never look synced"
    assert under_review(local), (
        "the Case F identity block must stay authoritative, not be overwritten"
    )
    # The refusal must be visible via the existing sync-error machinery,
    # not only a log line.
    assert local.get("sync_error_code") == "privacy_narrowing_stopped"
    assert any("did not reach the cloud" in str(e).lower() for e in result.get("errors") or []), result["errors"]
    assert "privacy_narrowing_stopped" in _narrowing_review_reasons(local_id)
    assert "cloud_audience:public" in _narrowing_review_reasons(local_id)

    # No baseline may record the narrowing as if it had landed.
    stored = cloud_sync._load_cloud_observation_snapshot(cloud_id)
    if stored:
        import json
        baseline_obs = json.loads(stored)["observation"]
        assert baseline_obs.get("visibility") != "private"

    # A stopped narrowing is terminal for this edit: the next sync does not
    # send it again.
    _sync(cloud)
    assert cloud.narrowing_saves == 1


# ── Finding 2: narrowing must use fresh state (deterministic race) ──────────


class _RaceLosingNarrowCloud(_FakeCloud):
    """Deterministically simulates a concurrent write landing on the SAME
    `visibility` column between this sync cycle's earlier remote fetch
    (`push_all`'s `remote_lookup`, captured as `public`) and the desktop's
    own narrowing save: the "other client's" write (with its version bump)
    is applied synchronously, right before the save runs, so the save's
    expected row_version no longer matches."""

    def __init__(self, concurrent_visibility="friends"):
        super().__init__()
        self._concurrent_visibility = concurrent_visibility
        self._race_armed = False
        self.narrowing_saves = 0
        self._save = self.save_observation_rpc
        self.save_observation_rpc = self._racing_save

    def arm_race(self):
        self._race_armed = True

    def _racing_save(self, request):
        params = request.params()
        if params.get("p_changes") == {"visibility": "private"}:
            self.narrowing_saves += 1
            if self._race_armed:
                self._race_armed = False
                row = self.rows[str(params["p_observation_id"])]
                row["visibility"] = self._concurrent_visibility
                row["row_version"] = int(row.get("row_version") or 1) + 1
        return self._save(request)


def test_privacy_narrowing_conflict_never_overwrites_concurrent_state(env):
    cloud = _RaceLosingNarrowCloud(concurrent_visibility="friends")
    local_id, cloud_id = _seed_contradictory_observation(cloud)
    cloud.rows[cloud_id]["visibility"] = "public"
    _sync(cloud)  # establishes the Case F blocked state
    assert under_review(_local(local_id))

    _edit_locally(local_id, sharing_scope="private")
    cloud.arm_race()
    result = _sync(cloud)

    # The "other client's" concurrent write must survive untouched: the
    # versioned save conflicts instead of overwriting it.
    assert cloud.rows[cloud_id]["visibility"] == "friends"

    local = _local(local_id)
    assert local["sync_status"] == "dirty"
    assert under_review(local)
    assert local.get("sync_error_code") == "privacy_narrowing_stopped"
    assert any("did not reach the cloud" in str(e).lower() for e in result.get("errors") or []), result["errors"]
    # The review shows the audience the cloud holds now (D0 §8: stopped).
    assert "cloud_audience:friends" in _narrowing_review_reasons(local_id)

    stored = cloud_sync._load_cloud_observation_snapshot(cloud_id)
    if stored:
        import json
        baseline_obs = json.loads(stored)["observation"]
        assert baseline_obs.get("visibility") != "private"

    # Stopped, not retried automatically for the same edit.
    _sync(cloud)
    assert cloud.narrowing_saves == 1
    assert cloud.rows[cloud_id]["visibility"] == "friends"


def test_a_landed_narrowing_is_not_repeated_after_the_web_widens_again(env):
    """Codex D3-S2 finding 7: a narrowing ends with its edit. When the web
    later widens the audience, the same local value is no new edit and is not
    narrowed again over the later web change."""
    cloud = _RaceLosingNarrowCloud()
    local_id, cloud_id = _seed_contradictory_observation(cloud)
    cloud.rows[cloud_id]["visibility"] = "public"
    _sync(cloud)
    _edit_locally(local_id, sharing_scope="private")
    _sync(cloud)
    assert cloud.rows[cloud_id]["visibility"] == "private"

    cloud.rows[cloud_id]["visibility"] = "public"
    cloud.rows[cloud_id]["row_version"] = int(cloud.rows[cloud_id].get("row_version") or 1) + 1
    _sync(cloud)

    assert cloud.narrowing_saves == 1
    assert cloud.rows[cloud_id]["visibility"] == "public"


def test_a_narrowing_resumed_after_a_429_still_stops_on_conflict(env):
    """Codex D3-S2 finding 8: the stop is recorded wherever the narrowing's
    answer arrives (here a resend of the persisted attempt), in the same
    transaction that ends the attempt, and is never restarted."""
    cloud = _RaceLosingNarrowCloud()
    local_id, cloud_id = _seed_contradictory_observation(cloud)
    cloud.rows[cloud_id]["visibility"] = "public"
    _sync(cloud)
    _edit_locally(local_id, sharing_scope="private")
    real_save = cloud._save
    answers = iter(["429"])

    def first_rate_limited(request):
        from utils.cloud_sync_impl import observation_save as wire

        if request.params().get("p_changes") == {"visibility": "private"} and next(answers, None) == "429":
            cloud.narrowing_saves += 1
            return wire.SaveAnswer.parse({"status": "rate_limited", "retry_after_seconds": 1,
                                          "reason": "taxon_rate"})
        return real_save(request)

    cloud._save = first_rate_limited
    _sync(cloud)
    assert cloud_sync.load_outstanding_save_attempt(local_id) is not None
    # The web widens to friends before the resend; the resend conflicts.
    row = cloud.rows[cloud_id]
    row["visibility"] = "friends"
    row["row_version"] = int(row.get("row_version") or 1) + 1
    attempt = cloud_sync.load_outstanding_save_attempt(local_id)
    cloud_sync.update_save_attempt(local_id, attempt["mutation_id"], not_before=None)
    _sync(cloud)
    assert cloud_sync.load_outstanding_save_attempt(local_id) is None
    assert "privacy_narrowing_stopped" in _narrowing_review_reasons(local_id)
    sent = cloud.narrowing_saves
    _sync(cloud)
    assert cloud.narrowing_saves == sent, "a stopped narrowing is never restarted for the same edit"
    assert cloud.rows[cloud_id]["visibility"] == "friends"


def test_a_value_difference_without_a_visibility_edit_is_not_narrowed(env):
    """Codex D3-S2 finding 7: without a recorded edit of the visibility (D0
    §8's evidence), a local value narrower than the cloud is not sent."""
    from database import observation_sync_state

    cloud = _RaceLosingNarrowCloud()
    local_id, cloud_id = _seed_contradictory_observation(cloud)
    cloud.rows[cloud_id]["visibility"] = "public"
    _sync(cloud)
    _edit_locally(local_id, sharing_scope="private")
    conn = schema.get_connection()
    try:
        conn.execute("DELETE FROM observation_sync_intents WHERE observation_id = ? AND unit = ?",
                     (local_id, observation_sync_state.unit_for_column("sharing_scope")))
        conn.commit()
    finally:
        conn.close()
    _sync(cloud)
    assert cloud.narrowing_saves == 0
    assert cloud.rows[cloud_id]["visibility"] == "public"


def test_privacy_narrowing_succeeds_when_state_is_fresh(env):
    """Control: the versioned narrowing save still lands on the ordinary,
    non-racing path — the round-2 regression test's own contract."""
    cloud = _RaceLosingNarrowCloud(concurrent_visibility="friends")
    local_id, cloud_id = _seed_contradictory_observation(cloud)
    cloud.rows[cloud_id]["visibility"] = "public"
    _sync(cloud)

    _edit_locally(local_id, sharing_scope="private")
    result = _sync(cloud)  # race not armed

    assert cloud.rows[cloud_id]["visibility"] == "private"
    local = _local(local_id)
    assert under_review(local)
    assert not str(local.get("sync_error_code") or "").startswith("privacy_narrowing_")


# ── Finding 3: failed identity-clear read-back fails closed ─────────────────


def _arm_rename_clear(local_id):
    _edit_locally(
        local_id,
        genus="Funny", species="brown mushroom", common_name=None,
        sporely_taxon_id=None, taxon_identity_state="no_identity_evidence",
        taxon_identity_proof=None, taxon_identity_source_system=None,
        taxon_identity_namespace=None, taxon_identity_external_id=None,
        taxon_identity_raw_external_id=None,
        scientific_name_snapshot=None, taxon_rank_snapshot=None,
        allow_nulls=True,
    )


def _is_clear(params: dict) -> bool:
    return (params.get("p_identity") or {}).get("action") == "clear"


class _LostClearAnswerCloud(_FakeCloud):
    """The clear's save runs on the server, then its answer is lost (a
    transport failure after the commit), for every delivery in this sync."""

    def __init__(self):
        super().__init__()
        self.lose_clear_answers = False
        self._save = self.save_observation_rpc
        self.save_observation_rpc = self._lossy_save

    def _lossy_save(self, request):
        from utils.cloud_sync_impl.observation_save import SaveTransportError

        answer = self._save(request)
        if self.lose_clear_answers and _is_clear(request.params()):
            raise SaveTransportError("save_observation: no answer (simulated)")
        return answer


def _baseline_identity(cloud_id):
    import json

    stored = cloud_sync._load_cloud_observation_snapshot(cloud_id)
    return json.loads(stored)["observation"].get(cloud_sync.TAXON_IDENTITY_SYNC_FIELD) if stored else None


def test_identity_clear_lost_answer_fails_closed_then_settles(make_identity_env, monkeypatch):
    """D3 replacement of the read-back transport failure: the read-back GET
    is gone (deletion item 14, RETURNING proves the update), so the
    fail-closed case is the save's own answer lost after the server ran
    it. The clear is never counted as confirmed: the row stays dirty, the
    attempt stays outstanding and the baseline keeps 83668. The next sync
    settles that same attempt (no second clear) and only then advances."""
    from utils.cloud_sync_impl.observation_save_push import load_outstanding_save_attempt

    monkeypatch.setattr(cloud_sync, "_sleep_supabase_backoff", lambda attempt: None)
    cloud, local_id, cloud_id = make_identity_env(_LostClearAnswerCloud())
    _establish_proven_identity(cloud, local_id, cloud_id)
    _arm_rename_clear(local_id)

    cloud.lose_clear_answers = True
    # No answer after every delivery: the cloud is unreachable, and the sync
    # stops as for any outage (the attempt is persisted).
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _sync(cloud)

    assert cloud.rows[cloud_id]["selected_sporely_taxon_id"] is None, "the server did run the clear"
    local = _local(local_id)
    assert local["sync_status"] == "dirty", "a lost answer must stay dirty, never advance as verified"
    attempt = load_outstanding_save_attempt(local_id)
    assert attempt is not None and _is_clear({"p_identity": attempt["request"]["identity"]})
    assert _baseline_identity(cloud_id) == "sporely:83668", "the clear is not recorded as the baseline"

    cloud.lose_clear_answers = False
    saves_before = [c for c in cloud.saves.calls if c["rpc"] == "save_observation"]
    result = _sync(cloud)

    assert result["errors"] == [], result["errors"]
    new_saves = [c for c in cloud.saves.calls if c["rpc"] == "save_observation"][len(saves_before):]
    assert not any(_is_clear(c["params"]) for c in new_saves), "settled, never re-sent as a new clear"
    assert any(c["rpc"] == "settle_save_attempt" for c in cloud.saves.calls)
    assert load_outstanding_save_attempt(local_id) is None
    assert _baseline_identity(cloud_id) == ""
    # A settled replay is classified once more before the row is clean
    # (D0 §7.3); that pass sends no identity again.
    calls_before = len(cloud.saves.calls)
    assert _sync(cloud)["errors"] == []
    assert not any(_is_clear(c["params"]) for c in cloud.saves.calls[calls_before:])
    assert _local(local_id)["sync_status"] == "synced"
    assert cloud.rows[cloud_id]["selected_sporely_taxon_id"] is None


class _MalformedAnswerCloud(_FakeCloud):
    """The clear's save runs; its answer row lacks the identity columns."""

    def __init__(self):
        super().__init__()
        self.malform_clear_answer = False
        self._save = self.save_observation_rpc
        self.save_observation_rpc = self._malformed_save

    def _malformed_save(self, request):
        import dataclasses

        answer = self._save(request)
        if self.malform_clear_answer and _is_clear(request.params()) and answer.row:
            self.malform_clear_answer = False
            row = dict(answer.row)
            row.pop("selected_sporely_taxon_id", None)
            row.pop("taxon_identity_state", None)
            return dataclasses.replace(answer, row=row)
        return answer


def test_identity_clear_malformed_answer_row_fails_closed(make_identity_env):
    """D3 replacement of the malformed read-back row: the answer row (the
    acknowledged baseline, D0 §7.3) lacks the identity columns. The clear
    is never recorded as confirmed: the identity baseline stays unknown
    (not ``""``), so a later contradicting cloud identity is a review, and
    the local rename is kept."""
    cloud, local_id, cloud_id = make_identity_env(_MalformedAnswerCloud())
    _establish_proven_identity(cloud, local_id, cloud_id)
    _arm_rename_clear(local_id)

    cloud.malform_clear_answer = True
    _sync(cloud)

    assert cloud.clear_rpcs_since(0), "the clear was sent"
    assert _baseline_identity(cloud_id) is None, "a row without its identity never confirms the clear"
    local = _local(local_id)
    assert (local["genus"], local["species"]) == ("Funny", "brown mushroom")
    assert local["sync_status"] in {"synced", "dirty"}


class _EmptyAnswerCloud(_FakeCloud):
    """The clear's save runs; its ``updated`` answer carries no row. Before
    the desktop could read the row again, the web edits the notes."""

    def __init__(self):
        super().__init__()
        self.empty_clear_answer = False
        self._save = self.save_observation_rpc
        self.save_observation_rpc = self._empty_save
        self._web_edit_pending = False

    def _empty_save(self, request):
        import dataclasses

        answer = self._save(request)
        if self.empty_clear_answer and _is_clear(request.params()):
            self.empty_clear_answer = False
            cloud_id = str(request.params()["p_observation_id"])
            # A web edit lands right after the save, before any later read.
            self.edit_from_other_device(cloud_id, notes="web edit after the save")
            return dataclasses.replace(answer, row=None)
        return answer


def test_identity_clear_answer_without_row_fails_closed(make_identity_env):
    """D3 replacement of the empty read-back: an ``updated`` answer without
    its row leaves ``A`` unknown. The row must not be acknowledged with a
    LATER read of the cloud row (a read-back), which would bake a web edit
    made after the save into the baseline without applying it locally: the
    web edit must reach the local row, or the row must stay pending."""
    cloud, local_id, cloud_id = make_identity_env(_EmptyAnswerCloud())
    _establish_proven_identity(cloud, local_id, cloud_id)
    _arm_rename_clear(local_id)

    cloud.empty_clear_answer = True
    _sync(cloud)
    _sync(cloud)

    local = _local(local_id)
    assert cloud.rows[cloud_id]["notes"] == "web edit after the save"
    assert local["notes"] == "web edit after the save" or local["sync_status"] == "dirty", (
        "the web edit is lost: the baseline records it, the local row never gets it"
    )
