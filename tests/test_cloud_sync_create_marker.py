"""D3: the frozen create marker and the single-send INSERT (D0 §10).

The fake PostgREST of ``test_sync_key_observation_identity`` sits below the
real ``SporelyCloudClient`` at the HTTP-session layer, so the client's own
request, retry and error code runs unchanged; ``save_observation`` and
``settle_save_attempt`` are the shared fake server. It is not evidence of the
database guarantees (the isolated stack's wire check is): these tests pin
the desktop's decisions around a lost INSERT answer.
"""
from __future__ import annotations

import copy
import sqlite3
import uuid

import pytest
import requests

from database import observation_sync_state as sync_state
from database import schema
from database.models import ObservationDB
from tests.sync_state_helpers import under_review
from tests.test_sync_key_observation_identity import (  # noqa: F401  (fixture)
    USER_ID,
    FakePostgrest,
    _FakeResponse,
    _Killed,
    _create,
    _local,
    _make_proven,
    _push,
    _rpcs,
    two_desktops,
)
from utils import cloud_sync
from utils.cloud_sync_impl import fault_injection


class MarkerCloud(FakePostgrest):
    """The shared fake, with the failures a create can meet."""

    def __init__(self):
        super().__init__()
        self.drop_next_post = False        # the request is lost before the server
        self.gateway_after_insert = False  # 502 without a body after the INSERT ran
        self.connection_error_tables: set[str] = set()
        self.after_insert = None           # callable(row) before the answer is lost
        self.fail_key_lookups = 0          # GETs by sync_key answered 503
        self.markers_at_post: list[dict | None] = []
        self.local_id_for_marker: int | None = None

    def handle(self, method, url, *, headers, payload):
        table = url.split("/rest/v1/", 1)[-1].split("?", 1)[0]
        if method.upper() == "POST" and table in self.connection_error_tables:
            self.connection_error_tables.discard(table)
            self.requests.append({"method": "POST", "table": table, "path": table, "params": [],
                                  "headers": dict(headers), "payload": copy.deepcopy(payload)})
            raise requests.ConnectionError("connection reset")
        if method.upper() == "GET" and table == "observations" and "sync_key=eq." in url \
                and self.fail_key_lookups:
            self.fail_key_lookups -= 1
            self.requests.append({"method": "GET", "table": table, "path": table, "params": [],
                                  "headers": dict(headers), "payload": None})
            return _FakeResponse(503, {"message": "upstream unavailable"})
        return super().handle(method, url, headers=headers, payload=payload)

    def _post(self, payload, **_write_kw):
        if self.local_id_for_marker is not None:
            record = cloud_sync.load_create_marker(self.local_id_for_marker)
            self.markers_at_post.append(copy.deepcopy(record))
        if self.drop_next_post:
            self.drop_next_post = False
            raise requests.ConnectionError("the request never reached the server")
        lose_answer, self.timeout_after_next_insert = self.timeout_after_next_insert, False
        response = super()._post(payload)
        if response.status_code < 300 and (lose_answer or self.after_insert or self.gateway_after_insert):
            row = next(r for r in self.rows if r.get("sync_key") == payload.get("sync_key"))
            if self.after_insert is not None:
                hook, self.after_insert = self.after_insert, None
                hook(row)
            if self.gateway_after_insert:
                self.gateway_after_insert = False
                return _FakeResponse(502, None)
            raise requests.Timeout("read timed out after the INSERT landed")
        return response


#: The columns a ``set_sporely`` of the test's proven identity writes (D0 §4.1).
_PHASE_TWO_VALUES = dict(
    genus="Cortinarius", species="violaceus", common_name=None, species_guess="Cortinarius violaceus",
    selected_sporely_taxon_id=4242, taxon_identity_state="sporely_v2",
    taxon_identity_source_system="sporely", taxon_identity_namespace="sporely_taxon_id",
    taxon_identity_external_id="4242", taxon_identity_raw_external_id=None,
)


def _posts(cloud) -> list[dict]:
    return [r for r in cloud.requests if r["table"] == "observations" and r["method"] == "POST"]


def _marker(local_id: int) -> dict | None:
    return cloud_sync.load_create_marker(local_id)


def _saves(cloud) -> list[dict]:
    return [r for r in cloud.requests if r["path"] == "rpc/save_observation"]


def _deliver_phase_two(cloud: MarkerCloud, row: dict, local_id: int, **overrides) -> None:
    """Deliver the marker's frozen phase 2 to the fake server (as if this
    desktop had sent it before losing everything)."""
    phase2 = _marker(local_id)["marker"]["phase2"]
    params = {
        "p_observation_id": int(row["id"]), "p_expected_row_version": 1,
        "p_mutation_id": phase2["mutation_id"], "p_changes": dict(phase2["changes"]),
        "p_identity": dict(phase2["identity"]),
    }
    params.update(overrides)
    status, body, _ = cloud.saves.handle(USER_ID, "save_observation", params)
    assert status == 200, body


# ── The single send ─────────────────────────────────────────────────────


def test_a_lost_insert_answer_is_never_resent_and_the_found_row_is_adopted(two_desktops):
    cloud = MarkerCloud()
    local_id = _create(notes="plain name")
    cloud.local_id_for_marker = local_id
    cloud.timeout_after_next_insert = True
    assert _push(cloud.client())["errors"] == []
    assert len(_posts(cloud)) == 1, "the shared helper never resends an observation INSERT"
    [row] = cloud.rows_for()
    local = _local(local_id)
    assert str(local["cloud_id"]) == str(row["id"]) and local["sync_status"] == "synced"
    assert _marker(local_id) is None, "the link ends the marker"
    assert _rpcs(cloud) == [] and [w["method"] for w in cloud.observation_writes()] == ["POST"]
    # The marker was persisted before the request went out, with the payload sent.
    [at_post] = cloud.markers_at_post
    assert at_post is not None and at_post["state"] == "sending"
    assert at_post["marker"]["phase1"] == _posts(cloud)[0]["payload"]
    assert at_post["marker"]["phase2"] is None, "a plain name is one phase"


@pytest.mark.parametrize("failure", ["connection_error_after_insert", "gateway_after_insert"])
def test_an_ambiguous_insert_failure_is_one_post_then_a_lookup(two_desktops, failure):
    cloud = MarkerCloud()
    local_id = _create()
    if failure == "gateway_after_insert":
        cloud.gateway_after_insert = True
    else:
        cloud.after_insert = lambda row: (_ for _ in ()).throw(requests.ConnectionError("reset"))
    assert _push(cloud.client())["errors"] == []
    assert len(_posts(cloud)) == 1
    assert str(_local(local_id)["cloud_id"]) == str(cloud.rows_for()[0]["id"])


def test_other_posts_are_sent_once_too(two_desktops):
    """Rewritten in S2 (one write boundary): no POST is repeated below its
    caller any more; a lost answer is the caller's (the next sync's) to settle."""
    cloud = MarkerCloud()
    client = cloud.client()
    cloud.connection_error_tables.add("calibrations")
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        client._post("calibrations", {"calibration_uuid": "x"}, write="account.calibration")
    assert [r["table"] for r in cloud.requests if r["method"] == "POST"] == ["calibrations"]


def test_a_definite_refusal_ends_the_marker_and_the_next_sync_inserts_once(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    cloud.inject_post_error = __import__("tests.test_sync_key_observation_identity", fromlist=["_error"])._error(
        400, "23514", 'new row violates check constraint "observations_visibility_check"',
    )
    result = _push(cloud.client())
    assert len(result["errors"]) == 1
    assert _marker(local_id) is None, "a definite answer proves nothing was written"
    assert _push(cloud.client())["errors"] == []
    assert len(_posts(cloud)) == 2 and len(cloud.rows_for()) == 1


# ── Found rows (D0 §10 point 3) ─────────────────────────────────────────


def test_two_phase_lost_answer_adopts_at_version_one_and_sends_the_frozen_phase_two(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.local_id_for_marker = local_id
    cloud.timeout_after_next_insert = True
    assert _push(cloud.client())["errors"] == []
    [frozen] = cloud.markers_at_post
    phase2 = frozen["marker"]["phase2"]
    assert phase2 and phase2["identity"]["action"] == "set_sporely"
    sent = _posts(cloud)[0]["payload"]
    assert sent["genus"] is None and sent["species"] is None and sent["species_guess"] is None, (
        "phase 1 leaves the identity empty"
    )
    local = _local(local_id)
    [row] = cloud.rows_for()
    assert str(local["cloud_id"]) == str(row["id"]) and local["sync_status"] == "dirty"
    assert row["row_version"] == 1 and _saves(cloud) == []

    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    [save] = _saves(cloud)
    assert save["payload"]["p_mutation_id"] == phase2["mutation_id"], "phase 2 keeps its frozen id"
    assert save["payload"]["p_expected_row_version"] == 1
    row = cloud.rows_for()[0]
    assert row["selected_sporely_taxon_id"] == 4242 and row["genus"] == "Cortinarius"
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert _local(local_id)["sync_status"] == "synced"
    assert cloud.observation_writes() == [] and _rpcs(cloud) == []


def test_a_found_row_with_a_web_edit_goes_to_review_and_is_never_written(two_desktops):
    cloud = MarkerCloud()
    local_id = _create(notes="desktop")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="edited on the web")
    for _attempt in range(2):
        result = _push(cloud.client())
        assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
        assert _local(local_id)["cloud_id"] is None and under_review(_local(local_id))
    assert len(_posts(cloud)) == 1, "never re-INSERTed"
    assert cloud.rows_for()[0]["notes"] == "edited on the web"
    assert _marker(local_id) is not None, "the marker is kept until the user decides"


def test_a_two_phase_find_with_other_identity_values_is_a_review(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], selected_sporely_taxon_id=77)
    result = _push(cloud.client())
    assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
    assert _local(local_id)["cloud_id"] is None and _saves(cloud) == []


def test_empty_units_above_version_one_are_a_review_not_phase_two(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True

    def changed_and_changed_back(row):
        cloud.edit_elsewhere(row["id"], genus="Russula")
        cloud.edit_elsewhere(row["id"], genus=None)

    cloud.after_insert = changed_and_changed_back
    result = _push(cloud.client())
    assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
    assert cloud.rows_for()[0]["row_version"] == 3 and _saves(cloud) == []


@pytest.mark.parametrize("original", ["updated", "no_change"])
def test_phase_two_possibly_applied_is_settled_and_adopted_without_a_send(two_desktops, original):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True

    def phase_two_landed(row):
        if original == "no_change":
            # The web wrote the same identity first; phase 2 then changed nothing.
            _deliver_phase_two(cloud, row, local_id, p_mutation_id=str(uuid.uuid4()))
            phase2 = _marker(local_id)["marker"]["phase2"]
            _deliver_phase_two(cloud, row, local_id, p_expected_row_version=int(row["row_version"]))
            assert cloud.saves.receipts[(USER_ID, phase2["mutation_id"])]["original_status"] == "no_change"
        else:
            _deliver_phase_two(cloud, row, local_id)

    cloud.after_insert = phase_two_landed
    assert _push(cloud.client())["errors"] == []
    assert str(_local(local_id)["cloud_id"]) == str(cloud.rows_for()[0]["id"])
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert _rpcs(cloud) == ["rpc/settle_save_attempt"], "settled, never sent again"
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert cloud.observation_writes() == [] and _rpcs(cloud) == []
    assert _local(local_id)["sync_status"] == "synced"
    assert cloud.rows_for()[0]["selected_sporely_taxon_id"] == 4242


def test_phase_two_values_written_by_someone_else_settle_abandoned_and_converge(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], **_PHASE_TWO_VALUES)
    assert _push(cloud.client())["errors"] == []
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    [settle] = [r for r in cloud.requests if r["path"] == "rpc/settle_save_attempt"]
    phase2_id = settle["payload"]["p_mutation_id"]
    assert cloud.saves.receipts[(USER_ID, phase2_id)]["original_status"] == "abandoned"
    assert _saves(cloud) == []
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert _local(local_id)["sync_status"] == "synced"
    assert cloud.observation_writes() == [] and _saves(cloud) == []


# ── Nothing found, and a failed lookup ──────────────────────────────────


def test_nothing_found_is_create_uncertain_and_never_reinserted(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    cloud.drop_next_post = True
    result = _push(cloud.client())
    assert any("create uncertain" in str(error) for error in result["errors"]), result["errors"]
    local = _local(local_id)
    assert local["cloud_id"] is None and local["sync_status"] == "blocked"
    assert local["sync_error_code"] == "create_uncertain"
    assert _marker(local_id)["state"] == "uncertain"
    assert cloud.rows_for() == []
    assert cloud_sync.create_uncertain_observation_ids() == [local_id]

    for _attempt in range(2):
        _push(cloud.client())
    assert len(_posts(cloud)) == 1, "never re-INSERTed automatically"

    # The user chooses to upload it again: one new INSERT, same key.
    assert cloud_sync.recreate_uncertain_creates([local_id]) == [local_id]
    assert _local(local_id)["sync_status"] == "dirty"
    assert _push(cloud.client())["errors"] == []
    assert len(_posts(cloud)) == 2 and len(cloud.rows_for()) == 1
    local = _local(local_id)
    assert str(local["cloud_id"]) == str(cloud.rows_for()[0]["id"]) and local["sync_status"] == "synced"
    assert cloud_sync.create_uncertain_observation_ids() == []


def test_an_uncertain_create_that_lands_late_is_adopted_by_the_next_lookup(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    cloud.drop_next_post = True
    _push(cloud.client())
    payload = _marker(local_id)["marker"]["phase1"]
    late = cloud._new_row({**payload, "user_id": USER_ID})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, late)
    cloud.rows.append(late)  # the lost request reached the server after all

    assert _push(cloud.client())["errors"] == []
    local = _local(local_id)
    assert str(local["cloud_id"]) == str(late["id"]) and local["sync_status"] == "synced"
    assert local["sync_error_code"] is None
    assert len(_posts(cloud)) == 1


def test_a_failed_lookup_decides_nothing_and_is_retried(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    cloud.timeout_after_next_insert = True
    cloud.fail_key_lookups = 99
    with pytest.raises(cloud_sync.CloudTemporarilyUnavailableError):
        _push(cloud.client())
    assert _marker(local_id)["state"] == "sending"
    assert _local(local_id)["cloud_id"] is None and _local(local_id)["sync_status"] != "blocked"
    cloud.fail_key_lookups = 0
    assert _push(cloud.client())["errors"] == []
    assert str(_local(local_id)["cloud_id"]) == str(cloud.rows_for()[0]["id"])
    assert len(_posts(cloud)) == 1


# ── Phase 2 runs only against version 1 ─────────────────────────────────


def test_an_unsent_phase_two_is_dropped_when_the_row_moved_and_review_decides(two_desktops, monkeypatch):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True
    assert _push(cloud.client())["errors"] == []  # adopted at version 1, phase 2 waiting
    cloud.edit_elsewhere(cloud.rows_for()[0]["id"], selected_sporely_taxon_id=77)
    result = _push(cloud.client())
    assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
    assert _saves(cloud) == [], "phase 2 runs automatically only against version 1"
    assert cloud.rows_for()[0]["selected_sporely_taxon_id"] == 77


def test_an_identity_edited_after_the_freeze_drops_the_frozen_phase_two(two_desktops):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True
    assert _push(cloud.client())["errors"] == []
    ObservationDB.update_observation(local_id, genus="Russula", species="emetica")
    cloud.requests.clear()
    _push(cloud.client())
    assert _saves(cloud) == [], "the frozen identity is no longer the user's: never sent"
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    [save] = _saves(cloud)
    assert save["payload"]["p_identity"]["genus"] == "Russula"
    assert cloud.rows_for()[0]["genus"] == "Russula"


def test_a_later_local_edit_of_a_one_phase_create_stays_a_local_change(two_desktops, monkeypatch):
    cloud = MarkerCloud()
    local_id = _create(notes="as sent")
    monkeypatch.setenv(fault_injection.SYNC_FAULT_ENV_VAR, "after_insert")
    with pytest.raises(_Killed):
        _push(cloud.client())
    monkeypatch.delenv(fault_injection.SYNC_FAULT_ENV_VAR)
    ObservationDB.update_observation(local_id, notes="edited after the freeze")
    result = _push(cloud.client())
    assert result["errors"] == []
    local = _local(local_id)
    assert local["cloud_id"] is not None
    assert cloud.rows_for()[0]["notes"] == "as sent", "adoption never PATCHes"
    assert _push(cloud.client())["errors"] == []
    assert cloud.rows_for()[0]["notes"] == "edited after the freeze", "the edit is not lost"
    assert _local(local_id)["sync_status"] == "synced"


# ── Restart in every window ─────────────────────────────────────────────


def test_restart_after_the_marker_before_the_post_is_uncertain_not_resent(two_desktops, monkeypatch):
    cloud = MarkerCloud()
    local_id = _create()
    monkeypatch.setenv(fault_injection.SYNC_FAULT_ENV_VAR, "after_create_marker")
    with pytest.raises(_Killed):
        _push(cloud.client())
    monkeypatch.delenv(fault_injection.SYNC_FAULT_ENV_VAR)
    assert _marker(local_id)["state"] == "sending" and _posts(cloud) == []
    result = _push(cloud.client())
    assert any("create uncertain" in str(error) for error in result["errors"])
    assert _posts(cloud) == [] and cloud.rows_for() == []


@pytest.mark.parametrize("proven", [False, True])
def test_restart_after_the_insert_adopts_from_the_marker(two_desktops, monkeypatch, proven):
    cloud = MarkerCloud()
    local_id = _create()
    if proven:
        _make_proven(local_id)
    monkeypatch.setenv(fault_injection.SYNC_FAULT_ENV_VAR, "after_insert")
    with pytest.raises(_Killed):
        _push(cloud.client())
    monkeypatch.delenv(fault_injection.SYNC_FAULT_ENV_VAR)
    frozen = _marker(local_id)
    assert frozen is not None
    assert _push(cloud.client())["errors"] == []
    assert _push(cloud.client())["errors"] == []
    assert len(_posts(cloud)) == 1
    if proven:
        [save] = _saves(cloud)
        assert save["payload"]["p_mutation_id"] == frozen["marker"]["phase2"]["mutation_id"]
        assert cloud.rows_for()[0]["selected_sporely_taxon_id"] == 4242
    assert _local(local_id)["sync_status"] == "synced"


def test_restart_after_the_link_before_phase_two_delivers_the_frozen_request(two_desktops, monkeypatch):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.local_id_for_marker = local_id

    def killed(*_args, **_kwargs):
        raise _Killed()

    monkeypatch.setattr(cloud_sync, "save_created_identity", killed)
    with pytest.raises(_Killed):
        _push(cloud.client())
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    assert _marker(local_id) is None, "the link ended the marker"
    attempt = cloud_sync.load_outstanding_save_attempt(local_id)
    frozen_id = cloud.markers_at_post[0]["marker"]["phase2"]["mutation_id"]
    assert attempt["mutation_id"] == frozen_id and attempt["deliveries"] == 0

    assert _push(cloud.client())["errors"] == []
    [save] = _saves(cloud)
    assert save["payload"]["p_mutation_id"] == frozen_id
    assert cloud.rows_for()[0]["selected_sporely_taxon_id"] == 4242
    assert len(_posts(cloud)) == 1


def test_restart_after_phase_two_was_sent_settles_its_frozen_id(two_desktops, monkeypatch):
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    real_handle = cloud.saves.handle

    def applied_then_killed(user, name, params):
        answered = real_handle(user, name, params)
        if name == "save_observation":
            raise _Killed()
        return answered

    cloud.saves.handle = applied_then_killed
    with pytest.raises(_Killed):
        _push(cloud.client())
    cloud.saves.handle = real_handle
    assert cloud.rows_for()[0]["selected_sporely_taxon_id"] == 4242
    assert len(_posts(cloud)) == 1
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert _rpcs(cloud) == ["rpc/settle_save_attempt"], "an outcome-unknown phase 2 is settled, not resent"
    assert _push(cloud.client())["errors"] == []
    assert _local(local_id)["sync_status"] == "synced"
    assert _posts(cloud) == []


# ── Migration of local state ────────────────────────────────────────────


def test_marker_table_migrates_and_round_trips(tmp_path, monkeypatch):
    db_path = tmp_path / "old.db"
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "CREATE TABLE observations (id INTEGER PRIMARY KEY, cloud_id TEXT, sync_key TEXT, "
            "sync_status TEXT, date TEXT)"
        )
        connection.execute("INSERT INTO observations (id, sync_key, sync_status) VALUES (1, 'k', 'dirty')")
    with sqlite3.connect(db_path) as connection:
        sync_state.ensure_observation_sync_state_schema(connection.cursor())
        assert sync_state.load_create_marker(connection.cursor(), 1) is None, "older rows have no marker"
        assert sync_state.store_create_marker(
            connection.cursor(), 1, sync_key="k", link_generation=0, marker={"phase1": {"a": 1}, "phase2": None},
        )
        assert not sync_state.store_create_marker(
            connection.cursor(), 1, sync_key="other", link_generation=0, marker={},
        ), "a marker is stored only for the row's own key"
    with sqlite3.connect(db_path) as connection:
        sync_state.ensure_observation_sync_state_schema(connection.cursor())  # idempotent
        record = sync_state.load_create_marker(connection.cursor(), 1)
        assert record["marker"] == {"phase1": {"a": 1}, "phase2": None} and record["state"] == "sending"
        sync_state.forget_cloud_binding(connection.cursor(), 1, status="dirty")
        assert sync_state.load_create_marker(connection.cursor(), 1) is None, "unlink ends the marker"


def test_a_row_from_an_older_build_keeps_the_pre_marker_adoption(two_desktops, monkeypatch):
    """No marker: a 23505 adopts against the local row, as before (an older
    build INSERTed the name with the identity step still to run)."""
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    older = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key})  # the name, no concept
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, older)
    cloud.rows.append(older)
    assert _marker(local_id) is None
    result = _push(cloud.client())
    assert result["errors"] == [], result["errors"]
    assert str(_local(local_id)["cloud_id"]) == str(older["id"])
    assert _marker(local_id) is None
    assert _local(local_id)["sync_status"] == "dirty", "the identity step is still to send"
    assert _push(cloud.client())["errors"] == []
    assert cloud.rows_for()[0]["selected_sporely_taxon_id"] == 4242
    assert len(cloud.rows_for()) == 1


# ── Codex challenge regressions (2026-12-17) ────────────────────────────


def test_unsent_phase_two_with_units_changed_and_changed_back_is_a_review(two_desktops):
    """Finding 1: empty units above version 1 never become an automatic write."""
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True
    assert _push(cloud.client())["errors"] == []  # adopted at version 1, phase 2 waiting
    row_id = cloud.rows_for()[0]["id"]
    cloud.edit_elsewhere(row_id, genus="Russula")
    cloud.edit_elsewhere(row_id, genus=None)
    for _attempt in range(2):
        result = _push(cloud.client())
        assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
        assert _saves(cloud) == []
    assert cloud.rows_for()[0]["genus"] is None and under_review(_local(local_id))


def test_a_second_sender_cannot_replace_a_frozen_marker(two_desktops):
    """Finding 2: only one sender may freeze a create."""
    local_id = _create()
    local = _local(local_id)
    marker = cloud_sync.freeze_create_marker(
        local, {"sync_key": local["sync_key"], "visibility": "private"}, sync_key=local["sync_key"],
        edit_seq=int(local["sync_edit_seq"]), link_generation=int(local["sync_link_generation"]),
    )
    assert cloud_sync.persist_create_marker(local_id, marker)
    other = dict(marker, frozen_at="another sender")
    assert not cloud_sync.persist_create_marker(local_id, other)
    assert not cloud_sync.persist_create_marker(local_id, other, replace=True)
    assert cloud_sync.persist_create_marker(local_id, marker, replace=True), "its own sender may"


def test_a_phase_two_receipt_with_the_row_moved_on_and_back_is_adopted_not_stuck(two_desktops):
    """Finding 3: the row settle returns is rechecked and adopted, never the
    receipt's older image under a newer baseline."""
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True

    def phase_two_then_changed_back(row):
        _deliver_phase_two(cloud, row, local_id)
        cloud.edit_elsewhere(row["id"], selected_sporely_taxon_id=77)
        cloud.edit_elsewhere(row["id"], selected_sporely_taxon_id=4242)

    cloud.after_insert = phase_two_then_changed_back
    assert _push(cloud.client())["errors"] == []
    assert cloud.rows_for()[0]["row_version"] == 4
    for _sync in range(2):
        assert _push(cloud.client())["errors"] == []
    cloud.requests.clear()
    assert _push(cloud.client())["errors"] == []
    assert _rpcs(cloud) == [] and cloud.observation_writes() == []
    assert _local(local_id)["sync_status"] == "synced"
    assert cloud_sync.load_outstanding_save_attempt(local_id) is None


def test_a_marker_frozen_under_another_account_is_never_judged_here(two_desktops):
    """Finding 4: no lookup, no uncertain state, no Upload again under B."""
    cloud = MarkerCloud()
    local_id = _create()
    cloud.drop_next_post = True
    _push(cloud.client())
    assert _marker(local_id)["state"] == "uncertain"
    other = MarkerCloud()
    result = _push(other.client(user_id="1f2e3d4c-5b6a-4978-8695-a4b3c2d1e0f9"))
    assert any("another cloud account" in str(error) for error in result["errors"]), result["errors"]
    assert other.observation_writes() == []
    assert not [r for r in other.requests if ("sync_key", f"eq.{_local(local_id)['sync_key']}") in r["params"]]


def test_a_later_precision_confirmation_survives_the_adoption(two_desktops, monkeypatch):
    """Finding 9: only the confirmation the INSERT carried is consumed."""
    cloud = MarkerCloud()
    local_id = _create(location_precision="exact")
    monkeypatch.setenv(fault_injection.SYNC_FAULT_ENV_VAR, "after_insert")
    with pytest.raises(_Killed):
        _push(cloud.client())
    monkeypatch.delenv(fault_injection.SYNC_FAULT_ENV_VAR)
    cloud_sync.record_confirmed_location_precision(local_id, "fuzzed")
    _push(cloud.client())
    assert _local(local_id)["cloud_id"] is not None
    assert cloud_sync._confirmed_location_precision(local_id) == "fuzzed"


def test_discarding_an_unsent_phase_two_rechecks_it_in_the_transaction(two_desktops):
    """Finding 10: a phase 2 handed to the transport meanwhile is kept for settle."""
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    cloud.timeout_after_next_insert = True
    _push(cloud.client())
    attempt = cloud_sync.load_outstanding_save_attempt(local_id)
    assert cloud_sync.update_save_attempt(local_id, attempt["mutation_id"], deliveries=1, state="recorded")
    assert not cloud_sync.discard_save_attempt(local_id, attempt["mutation_id"], only_if_unsent=True)
    assert cloud_sync.load_outstanding_save_attempt(local_id)["deliveries"] == 1


def test_both_sides_making_the_same_edit_converge_instead_of_a_dead_end_review(two_desktops):
    """Finding 11: the found row differs from the marker but equals the local row."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    cloud.timeout_after_next_insert = True

    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B")
    result = _push(cloud.client())
    assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
    ObservationDB.update_observation(local_id, notes="B")  # the same edit on the desktop
    # The open review is reported (only the gate ends it).
    assert all("(review_open)" in str(e) for e in _push(cloud.client())["errors"])
    # Linked (the copies hold the same); the review ends by the gate's
    # acknowledgement of identical copies (the review rule).
    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": local_id, "cloud_id": str(cloud.rows_for()[0]["id"])}])
    assert manual == [] and errors == [], (manual, errors)
    local = _local(local_id)
    assert str(local["cloud_id"]) == str(cloud.rows_for()[0]["id"]) and not under_review(local)
    assert _push(cloud.client())["errors"] == []
    assert _local(local_id)["sync_status"] == "synced" and len(_posts(cloud)) == 1


def test_a_redirected_insert_is_not_followed_and_is_resolved_by_lookup(two_desktops):
    """Finding 12: a 3xx never repeats or converts the INSERT."""
    cloud = MarkerCloud()
    local_id = _create()
    seen = {}
    original = cloud._post

    def redirected(payload, **_write_kw):
        seen["answer"] = original(payload)
        return _FakeResponse(307, None, {"Location": "https://elsewhere.invalid/rest/v1/observations"})

    cloud._post = redirected
    assert _push(cloud.client())["errors"] == []
    assert len(_posts(cloud)) == 1
    assert str(_local(local_id)["cloud_id"]) == str(cloud.rows_for()[0]["id"])


def test_an_incomplete_marker_never_authorizes_adoption():
    """Finding 13."""
    row = {"id": 1, "row_version": 1, "notes": "web", "visibility": "public", "sync_key": "k"}
    assert cloud_sync.classify_found_row({"version": 1, "phase1": {}}, row)[0] == "review"
    assert cloud_sync.classify_found_row(
        {"version": 99, "sync_key": "k", "phase1": {"sync_key": "k", "visibility": "public"}, "phase2": None}, row,
    )[0] == "review"


def _make_unresolved(local_id: int, external_id: str) -> None:
    with sqlite3.connect(schema.get_database_path()) as connection:
        connection.execute(
            "UPDATE observations SET sporely_taxon_id = NULL, taxon_identity_state = 'external_unresolved', "
            "taxon_identity_proof = NULL, taxon_identity_source_system = 'nortaxa', "
            "taxon_identity_namespace = 'nortaxa_taxon_id', taxon_identity_external_id = ?, "
            "taxon_identity_raw_external_id = ? WHERE id = ?",
            (external_id, external_id, local_id),
        )


def test_converged_names_with_another_unresolved_identity_are_not_converged(two_desktops):
    """Codex contract review: the convergence fallback compares the whole
    identity unit, never only the selected id (D0 §10 point 3)."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    _make_unresolved(local_id, "111")
    cloud.timeout_after_next_insert = True
    # Someone else writes a different unresolved identity with the same name.
    cloud.after_insert = lambda row: cloud.edit_elsewhere(
        row["id"], genus="Cortinarius", species="violaceus", species_guess="Cortinarius violaceus",
        taxon_identity_state="external_unresolved", taxon_identity_source_system="nortaxa",
        taxon_identity_namespace="nortaxa_taxon_id", taxon_identity_external_id="222",
        taxon_identity_raw_external_id="222",
    )
    result = _push(cloud.client())
    assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
    cloud.requests.clear()
    result = _push(cloud.client())
    local = _local(local_id)
    assert local["cloud_id"] is None and under_review(local), (
        "two different unresolved identities are not a convergence"
    )
    assert cloud.rows_for()[0]["taxon_identity_external_id"] == "222"
    assert _saves(cloud) == [] and len(_posts(cloud)) == 0


def test_the_same_unresolved_identity_on_both_sides_still_converges(two_desktops):
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    _make_unresolved(local_id, "111")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(
        row["id"], notes="B", genus="Cortinarius", species="violaceus",
        species_guess="Cortinarius violaceus",
        taxon_identity_state="external_unresolved", taxon_identity_source_system="nortaxa",
        taxon_identity_namespace="nortaxa_taxon_id", taxon_identity_external_id="111",
        taxon_identity_raw_external_id="111",
    )
    result = _push(cloud.client())
    assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
    ObservationDB.update_observation(local_id, notes="B")
    assert all("(review_open)" in str(e) for e in _push(cloud.client())["errors"])
    # Linked (the copies hold the same); the review ends by the gate's
    # acknowledgement of identical copies (the review rule).
    manual, errors = cloud_sync.finalize_sync_candidates(
        cloud.client(), [{"local_id": local_id, "cloud_id": str(cloud.rows_for()[0]["id"])}])
    assert manual == [] and errors == [], (manual, errors)
    local = _local(local_id)
    assert str(local["cloud_id"]) == str(cloud.rows_for()[0]["id"]) and not under_review(local)


# ── The create comparator's identity unit (Codex challenge of the fix) ──

_NAMES = {"genus": "Cortinarius", "species": "violaceus", "common_name": None}
_NO_IDENTITY = {
    "selected_sporely_taxon_id": None, "taxon_identity_state": None,
    "taxon_identity_source_system": None, "taxon_identity_namespace": None,
    "taxon_identity_external_id": None, "taxon_identity_raw_external_id": None,
}


def _local_unresolved(source, namespace, external_id, raw=None) -> dict:
    return {**_NAMES, "id": 1, "sporely_taxon_id": None, "taxon_identity_state": "external_unresolved",
            "taxon_identity_proof": None, "taxon_identity_source_system": source,
            "taxon_identity_namespace": namespace, "taxon_identity_external_id": external_id,
            "taxon_identity_raw_external_id": raw}


def _remote_unresolved(source, namespace, external_id, raw=None) -> dict:
    return {**_NAMES, "id": 7, **_NO_IDENTITY, "taxon_identity_state": "external_unresolved",
            "taxon_identity_source_system": source, "taxon_identity_namespace": namespace,
            "taxon_identity_external_id": external_id, "taxon_identity_raw_external_id": raw}


def test_the_comparator_compares_each_provider_column_not_a_joined_key():
    # The identity operation sends the local raw value (the external id when
    # none is stored), so the create's own row holds it.
    local = _local_unresolved("nortaxa", "taxon:id", "123")
    assert cloud_sync.observation_create_content_matches(
        local, _remote_unresolved("nortaxa", "taxon:id", "123", "123"),
    )
    assert not cloud_sync.observation_create_content_matches(
        local, _remote_unresolved("nortaxa", "taxon", "id:123", "123"),
    )
    # The verbatim raw value never decides (the review compares no raw value
    # either, so a row refused here would stay unlinked with nothing to show).
    assert cloud_sync.observation_create_content_matches(
        _local_unresolved("nortaxa", "nortaxa_taxon_id", "123", "NBIC:123"),
        _remote_unresolved("nortaxa", "nortaxa_taxon_id", "123", None),
    )


def test_beside_the_same_concept_the_cloud_tuple_is_provenance_not_a_difference():
    """A released desktop wrote the selected ID through the legacy RPC, which
    stores the Sporely tuple; the desktop's proof came from a NorTaxa tuple.
    The one-time legacy recovery must still link it (never a duplicate)."""
    proven = {**_NAMES, "id": 1, "sporely_taxon_id": 4242, "taxon_identity_state": "sporely_v2",
              "taxon_identity_proof": "external_id_resolution", "taxon_identity_source_system": "nortaxa",
              "taxon_identity_namespace": "nortaxa_taxon_id", "taxon_identity_external_id": "502",
              "taxon_identity_raw_external_id": "NBIC:502"}
    legacy = {**_NAMES, "id": 7, **_NO_IDENTITY, "selected_sporely_taxon_id": 4242,
              "taxon_identity_state": "sporely_v2", "taxon_identity_source_system": "sporely",
              "taxon_identity_namespace": "sporely_taxon_id", "taxon_identity_external_id": "4242"}
    assert cloud_sync.observation_create_content_matches(proven, legacy)
    assert not cloud_sync.observation_create_content_matches(proven, {**legacy, "selected_sporely_taxon_id": 77})


def test_the_comparator_expects_what_the_create_sends():
    """A cloud-selected unverified ID is never asserted (a name-only
    create), and a Sporely-namespace tuple travels as unresolved."""
    unverified = {**_NAMES, "id": 1, "sporely_taxon_id": 4242, "taxon_identity_state": "sporely_v2",
                  "taxon_identity_proof": "cloud_selected_unverified"}
    assert cloud_sync.observation_create_content_matches(unverified, {**_NAMES, "id": 7, **_NO_IDENTITY})
    sporely_tuple = _local_unresolved("sporely", "sporely_taxon_id", "4242")
    assert cloud_sync.observation_create_content_matches(
        sporely_tuple, _remote_unresolved("sporely", "sporely_taxon_id", "4242", "4242"),
    )


def test_a_row_read_without_identity_columns_proves_nothing():
    local = {**_NAMES, "id": 1}
    remote = {**_NAMES, "id": 7, "selected_sporely_taxon_id": None}
    assert not cloud_sync.observation_create_content_matches(local, remote)
    assert cloud_sync.observation_create_content_matches(local, {**remote, **_NO_IDENTITY})
    proven = {**_NAMES, "id": 1, "sporely_taxon_id": 4242, "taxon_identity_state": "sporely_v2",
              "taxon_identity_proof": "taxonomy_v2_artifact"}
    stamp = "2026-10-01T00:00:00+00:00"
    phase_one = {"id": 7, "row_version": 1, "created_at": stamp, "updated_at": stamp,
                 "genus": None, "species": None, "selected_sporely_taxon_id": None}
    assert not cloud_sync.interrupted_phase_one(proven, phase_one)
    assert cloud_sync.interrupted_phase_one(proven, {**phase_one, **_NO_IDENTITY})
    assert not cloud_sync.interrupted_identity_step(
        proven, {**_NAMES, **{k: v for k, v in _NO_IDENTITY.items() if k != "selected_sporely_taxon_id"},
                 "created_at": stamp, "updated_at": stamp},
    )


def test_a_never_updated_row_with_its_own_unresolved_identity_is_no_interrupted_step():
    proven = {**_NAMES, "id": 1, "sporely_taxon_id": 4242, "taxon_identity_state": "sporely_v2",
              "taxon_identity_proof": "taxonomy_v2_artifact"}
    stamp = "2026-10-01T00:00:00+00:00"
    empty = {**_NAMES, "id": 7, **_NO_IDENTITY, "created_at": stamp, "updated_at": stamp}
    assert cloud_sync.interrupted_identity_step(proven, empty)
    held = {**_remote_unresolved("nortaxa", "nortaxa_taxon_id", "222"), "created_at": stamp, "updated_at": stamp}
    assert not cloud_sync.interrupted_identity_step(proven, held)
    assert not cloud_sync.observation_create_content_matches(proven, held, allow_interrupted_identity=True)


# ── Codex challenge of the release candidate: create adoption ─────────

def _unresolved_mismatch_review():
    """A lost INSERT answer; the keyed copy holds another unresolved
    identity (222) than the desktop (111): a create-marker review."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    _make_unresolved(local_id, "111")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(
        row["id"], genus="Cortinarius", species="violaceus", species_guess="Cortinarius violaceus",
        taxon_identity_state="external_unresolved", taxon_identity_source_system="nortaxa",
        taxon_identity_namespace="nortaxa_taxon_id", taxon_identity_external_id="222",
        taxon_identity_raw_external_id="222",
    )
    result = _push(cloud.client())
    assert any("needs review" in str(error) for error in result["errors"]), result["errors"]
    assert _marker(local_id) is not None
    [row] = cloud.rows_for()
    return cloud, local_id, str(row["id"])


@pytest.mark.parametrize("choice", ["local", "cloud"])
def test_the_dialogs_identity_choice_settles_a_create_mismatch(two_desktops, choice):
    """Codex RC finding 6: the plan links the keyed copy before verifying
    the reviewed values; the link itself is no drift, and the user's choice
    makes both sides hold one identity."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, local_id, cloud_id)
    assert detail["field_rows"], "the review offers the identity"
    cloud.requests.clear()

    result = cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": row["field"], "choice": choice}
                  for row in detail["field_rows"]],
    })

    assert result["settled"], result
    local, [row] = _local(local_id), cloud.rows_for()
    expected = "111" if choice == "local" else "222"
    assert str(local["cloud_id"]) == cloud_id
    assert local["taxon_identity_external_id"] == row["taxon_identity_external_id"] == expected
    assert not under_review(local) and _posts(cloud) == []


def test_a_resolution_failing_after_the_adoption_link_restores_the_frozen_marker(two_desktops, monkeypatch):
    """Codex RC finding 6: the undone link puts the create marker back, so no
    sync sends a second INSERT (which would recreate a row deleted
    elsewhere)."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, local_id, cloud_id)
    frozen = _marker(local_id)["marker"]

    def refuse(*_args, **_kwargs):
        raise cloud_sync.CloudSyncError("refused before any write")

    with monkeypatch.context() as patched, pytest.raises(cloud_sync.CloudSyncError, match="before any write"):
        patched.setattr(cloud_sync, "_resolve_conflict_plan_linked", refuse)
        cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=cloud_id, plan={
            "baseline": detail["plan_baseline"],
            "items": [{"kind": "field", "field": row["field"], "choice": "local"}
                      for row in detail["field_rows"]],
        })

    local = _local(local_id)
    assert local["cloud_id"] is None
    restored = _marker(local_id)
    assert restored is not None and restored["marker"]["phase1"] == frozen["phase1"]
    assert restored["link_generation"] == local["sync_link_generation"]
    cloud.requests.clear()
    cloud.rows.clear()          # deleted elsewhere
    _push(client)
    _push(client)
    assert _posts(cloud) == [], "an observation INSERT is never repeated automatically"
    assert _local(local_id)["cloud_id"] is None


@pytest.mark.parametrize(("preset", "expected"), [("keep_local", "111"), ("keep_cloud", "222")])
def test_a_preset_never_settles_a_create_mismatch_with_the_identities_still_apart(two_desktops, preset,
                                                                                    expected):
    """Codex RC finding 7: Keep local / Keep cloud on a create-marker review
    settles only with both sides holding the chosen identity."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    client = cloud.client()
    cloud.requests.clear()

    result = cloud_sync.resolve_conflict(client, local_id, preset, cloud_id=cloud_id)

    assert result["settled"], result
    local, [row] = _local(local_id), cloud.rows_for()
    assert local["taxon_identity_external_id"] == row["taxon_identity_external_id"] == expected
    assert not under_review(local) and _posts(cloud) == []
    _push(client)
    assert _local(local_id)["sync_status"] == "synced"


@pytest.mark.parametrize(("preset", "expected"), [("keep_local", "111"), ("keep_cloud", "222")])
def test_a_preset_after_a_sync_key_conflict_settles_only_on_one_identity(two_desktops, preset, expected):
    """Codex RC finding 7, the 23505 form: no marker, the keyed row is judged
    against the local row; a preset still settles only on one identity."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    _make_unresolved(local_id, "111")
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    other = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key,
                            "taxon_identity_state": "external_unresolved",
                            "taxon_identity_source_system": "nortaxa",
                            "taxon_identity_namespace": "nortaxa_taxon_id",
                            "taxon_identity_external_id": "222", "taxon_identity_raw_external_id": "222"})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, other)
    cloud.rows.append(other)
    _push(cloud.client())
    local = _local(local_id)
    assert local["cloud_id"] is None and under_review(local), "precondition: an adoption review"
    client = cloud.client()

    result = cloud_sync.resolve_conflict(client, local_id, preset, cloud_id=str(other["id"]))

    assert result["settled"], result
    local, [row] = _local(local_id), cloud.rows_for()
    assert local["taxon_identity_external_id"] == row["taxon_identity_external_id"] == expected


def test_a_provider_tuple_mismatch_the_comparator_finds_is_reviewable(two_desktops):
    """Codex RC finding 9: the review encodes each provider column on its
    own, so ``taxon:id``/``123`` and ``taxon``/``id:123`` are two identities
    the dialog can show and the user can decide."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    with sqlite3.connect(schema.get_database_path()) as connection:
        connection.execute(
            "UPDATE observations SET sporely_taxon_id = NULL, taxon_identity_state = 'external_unresolved', "
            "taxon_identity_proof = NULL, taxon_identity_source_system = 'nortaxa', "
            "taxon_identity_namespace = 'taxon:id', taxon_identity_external_id = '123', "
            "taxon_identity_raw_external_id = '123' WHERE id = ?", (local_id,),
        )
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(
        row["id"], genus="Cortinarius", species="violaceus", species_guess="Cortinarius violaceus",
        taxon_identity_state="external_unresolved", taxon_identity_source_system="nortaxa",
        taxon_identity_namespace="taxon", taxon_identity_external_id="id:123",
        taxon_identity_raw_external_id="123",
    )
    _push(cloud.client())
    [row] = cloud.rows_for()
    client = cloud.client()

    detail = cloud_sync.get_conflict_detail(client, local_id, str(row["id"]))

    assert detail["has_manual_conflicts"], detail["field_rows"]
    result = cloud_sync.resolve_conflict(client, local_id, "keep_cloud", cloud_id=str(row["id"]))
    assert result["settled"], result
    local = _local(local_id)
    assert (local["taxon_identity_namespace"], local["taxon_identity_external_id"]) == ("taxon", "id:123")


def test_an_adoption_review_shows_a_local_clear_as_a_choice(two_desktops):
    """Codex RC round 1, finding 10: without a baseline a local clear read
    as unchanged and the copy's notes as an automatic cloud change. Every
    difference of an unlinked row beside its keyed copy is a choice."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B")
    _push(cloud.client())
    ObservationDB.update_observation(local_id, notes=None, allow_nulls=True)
    [row] = cloud.rows_for()
    client = cloud.client()

    manual, errors = cloud_sync.finalize_sync_candidates(
        client, [{"local_id": local_id, "cloud_id": str(row["id"])}])

    assert errors == [] and len(manual) == 1, (manual, errors)
    assert [r["field"] for r in manual[0]["detail"]["field_rows"]] == ["notes"]
    assert _local(local_id)["notes"] in (None, "") and _local(local_id)["cloud_id"] is None
    result = cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=str(row["id"]), plan={
        "baseline": manual[0]["detail"]["plan_baseline"],
        "items": [{"kind": "field", "field": "notes", "choice": "local"}],
    })
    assert result["settled"], result
    assert cloud.rows_for()[0]["notes"] in (None, "")


def test_the_plan_check_accepts_only_its_own_adoption_link():
    from utils.cloud_sync_impl.conflict_plan import (
        _conflict_plan_local_observation_fingerprint as local_fp,
        _conflict_plan_remote_observation_fingerprint as remote_fp,
        _verify_plan_baseline,
    )

    remote = {"id": "7", "notes": "B"}
    items = [{"kind": "field", "field": "notes", "choice": "local"}]

    def verify(reviewed_cloud_id, current_cloud_id, adopted="7"):
        baseline = {"local_observation": local_fp({"cloud_id": reviewed_cloud_id, "notes": "A"}),
                    "remote_observation": remote_fp(remote)}
        _verify_plan_baseline(baseline, items, local_obs={"cloud_id": current_cloud_id, "notes": "A"},
                              remote_obs=remote, local_images=[], remote_images=[],
                              local_measurements=[], remote_measurements=[], adopted_cloud_id=adopted)

    verify(None, "7")                       # the resolution's own link
    for reviewed, current, adopted in ((None, "8", "7"), ("7", "8", "7"), (None, "7", None)):
        with pytest.raises(cloud_sync.CloudSyncError):
            verify(reviewed, current, adopted)   # another link, a relink, a link not made by this plan


def test_a_push_that_read_the_row_before_a_marker_was_restored_never_deletes_it(two_desktops, monkeypatch):
    """Codex RC round 1, finding 8: a push holding the row as read before a
    resolution's undone link (generation 0) must not delete the marker the
    undo restored (generation 1), nor INSERT."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    client = cloud.client()
    stale = dict(ObservationDB.get_observation(local_id))
    detail = cloud_sync.get_conflict_detail(client, local_id, cloud_id)

    def refuse(*_args, **_kwargs):
        raise cloud_sync.CloudSyncError("refused before any write")

    with monkeypatch.context() as patched, pytest.raises(cloud_sync.CloudSyncError):
        patched.setattr(cloud_sync, "_resolve_conflict_plan_linked", refuse)
        cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=cloud_id, plan={
            "baseline": detail["plan_baseline"], "items": [],
        })
    restored = _marker(local_id)
    assert restored is not None and restored["link_generation"] != int(stale["sync_link_generation"] or 0)
    cloud.requests.clear()
    cloud.rows.clear()          # deleted elsewhere

    with pytest.raises(cloud_sync.CloudSyncError):
        client.push_observation(stale)

    assert _marker(local_id) == restored
    assert _posts(cloud) == []


def test_a_sync_key_conflict_with_a_differing_copy_keeps_the_marker(two_desktops):
    """Codex RC round 1, finding 9: a 23505 whose keyed copy differs is an
    adoption review; the marker stays, so a copy deleted elsewhere is never
    recreated by a second INSERT."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    other = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key, "notes": "B"})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, other)
    cloud.rows.append(other)
    _push(cloud.client())
    local = _local(local_id)
    assert local["cloud_id"] is None and under_review(local)
    assert _marker(local_id) is not None
    cloud.rows.clear()          # deleted elsewhere
    cloud.requests.clear()

    _push(cloud.client())
    _push(cloud.client())

    assert _posts(cloud) == [], "an observation INSERT is never repeated automatically"
    assert _local(local_id)["cloud_id"] is None


def test_the_escaped_identity_key_never_equals_a_key_of_the_original_form():
    """Codex re-challenge round 1, finding 11: an escaped key is never equal
    to a stored key of the original form."""
    key = cloud_sync._identity_sync_key
    assert key("external", None, "nortaxa", "nortaxa_taxon_id", "502") == "external:nortaxa:nortaxa_taxon_id:502"
    assert key("external", None, "s", "taxon:id", "123") != key("external", None, "s", "taxon", "id:123")
    old_form = "external:s:n:x%3Ay"           # a stored key of a literal "x%3Ay"
    assert key("external", None, "s", "n", "x:y") != old_form
    assert key("external", None, "s", "n", "x%3Ay") != key("external", None, "s", "n", "x:y")


def test_a_sync_key_conflict_whose_lookup_fails_keeps_the_marker(two_desktops):
    """Codex re-challenge round 2, finding 8: a failed lookup after a 23505
    decides nothing; the marker stays, so no INSERT is sent again."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    other = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key, "notes": "B"})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, other)
    cloud.rows.append(other)
    cloud.fail_key_lookups = 5
    try:
        _push(cloud.client())
    except cloud_sync.CloudSyncError:
        pass                    # the cloud is reported unavailable
    assert _local(local_id)["cloud_id"] is None and _marker(local_id) is not None
    cloud.fail_key_lookups = 0
    cloud.rows.clear()          # deleted elsewhere
    cloud.requests.clear()

    _push(cloud.client())
    _push(cloud.client())

    assert _posts(cloud) == []


def test_an_interrupted_adoption_resolution_never_lets_the_push_overwrite_the_copy(two_desktops):
    """Codex re-challenge round 2, finding 7: a resolution that linked the
    keyed copy and stopped before its acknowledgement leaves an unread
    review; the ordinary push sends nothing over the copy, and the review
    still shows every difference as a choice."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B")
    _push(cloud.client())
    [row] = cloud.rows_for()
    client = cloud.client()

    cloud_sync._link_sync_key_adoption_conflict(client, local_id, str(row["id"]))   # then interrupted
    assert str(_local(local_id)["cloud_id"]) == str(row["id"])
    _push(client)
    _push(client)

    assert cloud.rows_for()[0]["notes"] == "B"
    assert _local(local_id)["notes"] == "A"
    detail = cloud_sync.get_conflict_detail(client, local_id, str(row["id"]))
    assert [r["field"] for r in detail["field_rows"]] == ["notes"]


def test_an_old_adoption_undo_never_erases_a_newer_binding(two_desktops):
    """Codex re-challenge round 2, finding 10."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    client = cloud.client()
    link = cloud_sync._link_sync_key_adoption_conflict(client, local_id, cloud_id)
    import sqlite3 as _sqlite
    with _sqlite.connect(schema.get_database_path()) as connection:
        connection.execute("UPDATE observations SET sync_link_generation = sync_link_generation + 1 "
                           "WHERE id = ?", (local_id,))

    cloud_sync._revert_sync_key_adoption_link(local_id, link)

    assert str(_local(local_id)["cloud_id"]) == cloud_id, "another binding's link is left alone"


# ── Codex re-challenge, round 3 (create adoption) ───────────────────────

def _notes_adoption_review():
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B")
    _push(cloud.client())
    [row] = cloud.rows_for()
    return cloud, local_id, str(row["id"])


def test_the_gate_never_runs_an_automatic_plan_on_an_adoption_review(two_desktops, monkeypatch):
    """Round 3, A1: automatic media beside an adoption review never links or
    settles it; the whole review goes to the dialog."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    client = cloud.client()
    real = cloud_sync.get_conflict_detail

    def with_media(*args, **kwargs):
        detail = real(*args, **kwargs)
        detail["automatic_decisions"]["media"] = [{"kind": "image", "side": "cloud_only", "cloud_id": "c1"}]
        return detail

    monkeypatch.setattr(cloud_sync, "get_conflict_detail", with_media)
    monkeypatch.setattr(cloud_sync, "resolve_conflict_plan",
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError("no automatic plan")))

    manual, errors = cloud_sync.finalize_sync_candidates(client, [{"local_id": local_id, "cloud_id": cloud_id}])

    assert errors == [] and [m["local_id"] for m in manual] == [local_id]
    assert _local(local_id)["cloud_id"] is None


def _interrupted_adoption(cloud, local_id, cloud_id):
    cloud_sync._link_sync_key_adoption_conflict(cloud.client(), local_id, cloud_id)   # then interrupted
    assert str(_local(local_id)["cloud_id"]) == cloud_id


def test_no_reader_marks_an_adoption_review_read(two_desktops):
    """Round 3, A2: a later review record of the row (a habitat conflict)
    keeps the adoption review unread; the push never sends notes A."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    _interrupted_adoption(cloud, local_id, cloud_id)
    ObservationDB.update_observation(local_id, habitat="desktop habitat")
    cloud.edit_elsewhere(int(cloud_id), habitat="web habitat")
    cloud_sync._record_observation_review(local_id)
    _push(cloud.client())
    ObservationDB.update_observation(local_id, habitat="web habitat")
    _push(cloud.client())

    assert cloud.rows_for()[0]["notes"] == "B"
    with sqlite3.connect(schema.get_database_path()) as connection:
        assert connection.execute("SELECT cloud_read FROM observation_sync_reviews WHERE observation_id = ? "
                                  "AND unit = '*'", (local_id,)).fetchone()[0] == 0


def test_an_edit_during_the_link_still_leaves_the_adoption_review(two_desktops, monkeypatch):
    """Round 3, A3."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    client = cloud.client()
    real = client.pull_image_metadata

    def edit_during(*args, **kwargs):
        ObservationDB.update_observation(local_id, habitat="edited during the link")
        return real(*args, **kwargs)

    monkeypatch.setattr(client, "pull_image_metadata", edit_during)
    cloud_sync._link_sync_key_adoption_conflict(client, local_id, cloud_id)
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)

    assert cloud_sync._adoption_review_open(local_id)
    _push(cloud.client())
    assert cloud.rows_for()[0]["notes"] == "B"


def test_an_adoption_review_blocks_cloud_applies_too(two_desktops):
    """Round 3, A4: the push and the pull apply no cloud value to the row
    (a local identity clear is never replaced by the copy's tuple)."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    with sqlite3.connect(schema.get_database_path()) as connection:
        connection.execute(
            "UPDATE observations SET taxon_identity_state = NULL, taxon_identity_source_system = NULL, "
            "taxon_identity_namespace = NULL, taxon_identity_external_id = NULL, "
            "taxon_identity_raw_external_id = NULL WHERE id = ?", (local_id,))
    _interrupted_adoption(cloud, local_id, cloud_id)
    _push(cloud.client())
    client = cloud.client()
    cloud_sync.pull_all(client, remote_obs=client.list_remote_observations(), sync_calibrations=False,
                        materialize_remote_images=False, sync_images=False, full_pull=True)

    assert _local(local_id)["taxon_identity_external_id"] is None
    assert cloud_sync._adoption_review_open(local_id)


def test_the_adoption_link_keeps_the_marker_until_the_resolution_ends(two_desktops, monkeypatch):
    """Round 3, A5: the link never consumes the marker (whenever it was
    frozen); an undone link keeps whatever marker the row holds; the
    resolution's acknowledgement ends it."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    client = cloud.client()
    link = cloud_sync._link_sync_key_adoption_conflict(client, local_id, cloud_id)
    assert _marker(local_id) is not None, "the link keeps the marker"
    cloud_sync._revert_sync_key_adoption_link(local_id, link)
    restored = _marker(local_id)
    assert restored is not None and restored["link_generation"] == _local(local_id)["sync_link_generation"]

    detail = cloud_sync.get_conflict_detail(client, local_id, cloud_id)
    result = cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=cloud_id, plan={
        "baseline": detail["plan_baseline"],
        "items": [{"kind": "field", "field": r["field"], "choice": "cloud"} for r in detail["field_rows"]
                  if r.get("bundle_leader", True)],
    })
    assert result["settled"], result
    assert _marker(local_id) is None and not cloud_sync._adoption_review_open(local_id)


def test_the_undo_holds_its_transaction_across_the_binding_check(two_desktops, monkeypatch):
    """Round 3, A6: no other connection writes between the undo's binding
    check and its unlink."""
    cloud, local_id, cloud_id = _unresolved_mismatch_review()
    link = cloud_sync._link_sync_key_adoption_conflict(cloud.client(), local_id, cloud_id)
    from database import observation_sync_state as state
    real = state.forget_cloud_binding
    blocked = []

    def concurrent_relink(cursor, observation_id, *, status):
        other = sqlite3.connect(schema.get_database_path(), timeout=0.05)
        try:
            other.execute("UPDATE observations SET cloud_id = '9999' WHERE id = ?", (local_id,))
            other.commit()
        except sqlite3.OperationalError:
            blocked.append(True)
        finally:
            other.close()
        return real(cursor, observation_id, status=status)

    monkeypatch.setattr(state, "forget_cloud_binding", concurrent_relink)
    cloud_sync._revert_sync_key_adoption_link(local_id, link)

    assert blocked == [True]


def test_a_second_plan_for_the_same_observation_is_refused(two_desktops, monkeypatch):
    """Round 3, A7."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, local_id, cloud_id)
    plan = {"baseline": detail["plan_baseline"],
            "items": [{"kind": "field", "field": "notes", "choice": "cloud"}]}
    real = cloud_sync._resolve_conflict_plan_linked
    inner = []

    def overlapping(*args, **kwargs):
        try:
            cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=cloud_id, plan=plan)
        except cloud_sync.CloudSyncError as exc:
            inner.append(str(exc))
        return real(*args, **kwargs)

    monkeypatch.setattr(cloud_sync, "_resolve_conflict_plan_linked", overlapping)
    result = cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=cloud_id, plan=plan)

    assert inner and "already being resolved" in inner[0]
    assert result["settled"], result


def test_a_local_sporely_namespace_tuple_matches_the_clouds_concept():
    """Round 3, A8."""
    local = _local_unresolved("sporely", "sporely_taxon_id", "222")
    remote = {**_NAMES, "id": 7, **_NO_IDENTITY, "selected_sporely_taxon_id": 222,
              "taxon_identity_state": "sporely_v2"}
    assert cloud_sync.observation_create_content_matches(local, remote)
    assert not cloud_sync.observation_create_content_matches(local, {**remote, "selected_sporely_taxon_id": 223})


def test_a_resolution_reports_an_edit_made_while_it_ran(two_desktops, monkeypatch):
    """Round 3, A9: a decided unit the user edited during the save stays in
    review, and the resolution is not settled."""
    from tests.test_cloud_sync_interleavings import _linked as _linked_obs

    cloud, obs_id, obs_cloud_id = _linked_obs(notes="first")
    from tests.test_sync_key_child_identity import _set as _set_row
    _set_row("observations", obs_id, notes="desktop", sync_status="dirty")
    cloud.edit_elsewhere("observations", int(obs_cloud_id), notes="web")
    client = cloud.client()
    from tests.test_sync_key_child_identity import _push as _push_child
    _push_child(client, images=False)
    real = client.save_observation_rpc

    def edit_during(request):
        ObservationDB.update_observation(obs_id, notes="edited during the save")
        return real(request)

    monkeypatch.setattr(client, "save_observation_rpc", edit_during)
    result = cloud_sync.resolve_conflict(client, obs_id, "keep_local", cloud_id=obs_cloud_id)

    assert not result["settled"], result


def test_a_failed_lookup_after_a_sync_key_conflict_still_adopts_an_older_upload(two_desktops, monkeypatch):
    """Round 3, A10 (a regression of 1985f85): after a 23505 whose lookup
    failed, the next sync judges the keyed copy against the local row, as
    the 23505 did; an older build's upload with its identity step pending
    is adopted, not reviewed."""
    cloud = MarkerCloud()
    local_id = _create()
    _make_proven(local_id)
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    older = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, older)
    cloud.rows.append(older)
    with monkeypatch.context() as patched:
        patched.setattr(cloud_sync, "adopt_observation_by_sync_key", lambda *a, **k: (_ for _ in ()).throw(
            cloud_sync.CloudSyncError("lookup failed (simulated)")))
        _push(cloud.client())
    assert _local(local_id)["cloud_id"] is None and _marker(local_id) is not None, "the lookup failed"

    result = _push(cloud.client())

    assert result["errors"] == [], result["errors"]
    assert str(_local(local_id)["cloud_id"]) == str(older["id"])
    _push(cloud.client())
    assert cloud.rows_for()[0]["selected_sporely_taxon_id"] == 4242
    assert len(cloud.rows_for()) == 1


# ── Codex re-challenge, round 4 (create adoption) ───────────────────────

def test_a_preset_waits_for_a_plan_in_progress_and_a_settled_link_is_never_undone(two_desktops, monkeypatch):
    """Round 4, finding 1."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, local_id, cloud_id)
    plan = {"baseline": detail["plan_baseline"], "items": [{"kind": "field", "field": "notes", "choice": "cloud"}]}
    inner = []

    def overlapping(*args, **kwargs):
        try:
            cloud_sync.resolve_conflict(client, local_id, "keep_cloud", cloud_id=cloud_id)
        except cloud_sync.CloudSyncError as exc:
            inner.append(str(exc))
        raise cloud_sync.CloudSyncError("the stale plan fails before any write")

    with monkeypatch.context() as patched, pytest.raises(cloud_sync.CloudSyncError):
        patched.setattr(cloud_sync, "_resolve_conflict_plan_linked", overlapping)
        cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=cloud_id, plan=plan)
    assert inner and "already being resolved" in inner[0]

    # A link a resolution settled (its review ended) is never undone.
    link = cloud_sync._link_sync_key_adoption_conflict(client, local_id, cloud_id)
    result = cloud_sync.resolve_conflict(client, local_id, "keep_cloud", cloud_id=cloud_id)
    assert result["settled"], result
    cloud_sync._revert_sync_key_adoption_link(local_id, link)
    assert str(_local(local_id)["cloud_id"]) == cloud_id
    cloud.requests.clear()
    _push(client)
    assert _posts(cloud) == []


def test_an_unlinked_adoption_review_is_never_adopted_by_the_push(two_desktops):
    """Round 4, finding 2: only identical copies link; the review stays."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    ObservationDB.update_observation(local_id, notes="C")
    cloud.edit_elsewhere(int(cloud_id), notes="A")

    _push(cloud.client())
    _push(cloud.client())

    assert cloud.rows_for()[0]["notes"] == "A"
    assert _local(local_id)["cloud_id"] is None and under_review(_local(local_id))


def test_a_keyed_copy_marker_survives_an_empty_lookup(two_desktops, monkeypatch):
    """Round 4, finding 3."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    other = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key, "notes": "B"})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, other)
    cloud.rows.append(other)
    _push(cloud.client())
    assert _marker(local_id)["state"] == "keyed_copy"
    hidden = list(cloud.rows)
    cloud.rows.clear()
    _push(cloud.client())
    assert _marker(local_id)["state"] == "keyed_copy"
    ObservationDB.update_observation(local_id, notes="C")
    cloud.rows.extend(hidden)
    cloud.edit_elsewhere(int(other["id"]), notes="A")

    _push(cloud.client())

    assert cloud.rows_for()[0]["notes"] == "A" and _local(local_id)["cloud_id"] is None


def test_an_adoption_plan_never_decides_a_difference_it_omits(two_desktops):
    """Round 4, finding 4."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B", citation="web citation")
    _push(cloud.client())
    [row] = cloud.rows_for()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, local_id, str(row["id"]))
    assert {"notes", "citation"} <= {r["field"] for r in detail["field_rows"]}

    result = cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=str(row["id"]), plan={
        "baseline": detail["plan_baseline"], "items": [{"kind": "field", "field": "notes", "choice": "cloud"}],
    })
    _push(client)

    assert not result["settled"], result
    assert cloud.rows_for()[0]["citation"] == "web citation"


def test_child_repairs_wait_for_an_adoption_review(two_desktops):
    """Round 4, finding 5."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    _interrupted_adoption(cloud, local_id, cloud_id)
    # S4b: the writer's lock over every child row of the observation.
    from database.schema import get_connection

    conn = get_connection()
    try:
        assert cloud_sync.children_review_lock(conn.cursor(), local_id, cloud_sync.AUTOMATIC)
    finally:
        conn.close()


def test_a_converged_adoption_review_is_acknowledged_by_the_gate(two_desktops):
    """Round 4, finding 13."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    _interrupted_adoption(cloud, local_id, cloud_id)
    ObservationDB.update_observation(local_id, notes="B")

    manual, errors = cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": local_id, "cloud_id": cloud_id}])

    assert manual == [] and errors == [], (manual, errors)
    assert not cloud_sync._adoption_review_open(local_id) and _marker(local_id) is None


def test_an_adoption_review_shows_a_differing_location_pair(two_desktops):
    """Round 4, finding 14."""
    cloud = MarkerCloud()
    local_id = _create(notes="A", gps_latitude=60.1, gps_longitude=10.2)
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B", location_source="none",
                                                          location_status="denied")
    _push(cloud.client())
    [row] = cloud.rows_for()

    detail = cloud_sync.get_conflict_detail(cloud.client(), local_id, str(row["id"]))

    fields = {r["field"] for r in detail["field_rows"]}
    assert {"gps_latitude", "location_status"} <= fields, fields


def test_keep_cloud_takes_the_clouds_guess_on_an_adoption_review(two_desktops):
    """Round 4, finding 16."""
    cloud = MarkerCloud()
    local_id = _create(notes="A", species_guess="desktop guess")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B", species_guess="web guess")
    _push(cloud.client())
    [row] = cloud.rows_for()

    result = cloud_sync.resolve_conflict(cloud.client(), local_id, "keep_cloud", cloud_id=str(row["id"]))

    assert result["settled"], result
    # The cloud's side of the guess is applied through the pull's guess rule
    # (derived from the names until C3); the desktop's own guess is gone.
    assert _local(local_id)["species_guess"] != "desktop guess"


# ── Codex re-challenge, round 5 ─────────────────────────────────────────

def test_a_late_refusal_never_ends_a_newer_marker(two_desktops):
    """Round 5, finding 1."""
    local_id = _create(notes="A")
    from utils.cloud_sync_impl import observation_create as create
    marker = create.freeze_create_marker(ObservationDB.get_observation(local_id), {"notes": "A"},
                                         sync_key=_local(local_id)["sync_key"], edit_seq=0,
                                         link_generation=int(_local(local_id)["sync_link_generation"] or 0))
    assert create.persist_create_marker(local_id, marker)
    create.delete_own_create_marker(local_id, "an older request's frozen_at")
    assert _marker(local_id) is not None
    create.delete_own_create_marker(local_id, marker["frozen_at"])
    assert _marker(local_id) is None


def test_an_undone_link_keeps_the_rows_edits_and_reviews(two_desktops):
    """Round 5, finding 2."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    link = cloud_sync._link_sync_key_adoption_conflict(cloud.client(), local_id, cloud_id)
    ObservationDB.update_observation(local_id, notes="C")
    cloud_sync._revert_sync_key_adoption_link(local_id, link)
    local = _local(local_id)
    assert local["cloud_id"] is None and under_review(local)
    cloud.edit_elsewhere(int(cloud_id), notes="A")
    _push(cloud.client())
    _push(cloud.client())
    assert cloud.rows_for()[0]["notes"] == "A" and _local(local_id)["notes"] == "C"


def test_an_edit_during_a_converged_adoption_keeps_the_review(two_desktops, monkeypatch):
    """Round 5, finding 3."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    ObservationDB.update_observation(local_id, notes="B")
    client = cloud.client()
    real = client.pull_image_metadata

    def edit_during(*args, **kwargs):
        ObservationDB.update_observation(local_id, notes="C")
        return real(*args, **kwargs)

    monkeypatch.setattr(client, "pull_image_metadata", edit_during)
    try:
        _push(client)
    except cloud_sync.CloudSyncError:
        pass
    monkeypatch.undo()
    two_desktops["A"].activate(monkeypatch)
    _push(cloud.client())
    assert cloud.rows_for()[0]["notes"] == "B"


def test_a_keyed_copy_under_review_links_only_identical_copies(two_desktops):
    """Round 5, finding 4."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    _make_proven(local_id)
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    other = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key, "notes": "B",
                            "selected_sporely_taxon_id": None, "taxon_identity_state": None})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, other)
    cloud.rows.append(other)
    _push(cloud.client())
    assert under_review(_local(local_id))
    ObservationDB.update_observation(local_id, notes="B")
    _push(cloud.client())
    _push(cloud.client())
    assert cloud.rows_for()[0]["selected_sporely_taxon_id"] is None


def test_a_keyed_copy_gone_can_be_uploaded_again(two_desktops):
    """Round 5, finding 14."""
    cloud = MarkerCloud()
    local_id = _create(notes="A")
    key = _local(local_id)["sync_key"]
    payload = cloud_sync._observation_push_payload(ObservationDB.get_observation(local_id), local=True)
    payload.pop("region_id", None)
    other = cloud._new_row({**payload, "user_id": USER_ID, "sync_key": key, "notes": "B"})
    __import__("tests.test_sync_key_observation_identity", fromlist=["_bump"])._bump(None, other)
    cloud.rows.append(other)
    _push(cloud.client())
    cloud.rows.clear()
    _push(cloud.client())
    assert local_id in cloud_sync.create_uncertain_observation_ids()
    assert cloud_sync.recreate_uncertain_creates([local_id]) == [local_id]


def test_image_tombstones_wait_for_an_adoption_review(two_desktops, monkeypatch):
    """Round 5, finding 16."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    _interrupted_adoption(cloud, local_id, cloud_id)
    from utils.cloud_sync_impl import tombstones
    monkeypatch.setattr(tombstones, "list_pending_image_tombstones", lambda: [
        {"deleted_cloud_id": "img-1", "local_image_id": 0, "local_observation_id": local_id}])
    calls = []
    client = type("C", (), {"soft_delete_image": lambda self, *a: calls.append(a)})()
    monkeypatch.setattr(tombstones, "reconcile_legacy_publish_exclusion_tombstones", lambda: {})
    tombstones._push_pending_image_tombstones(client)
    assert calls == []


def test_a_converged_adoption_with_other_statistics_goes_to_the_dialog(two_desktops, monkeypatch):
    """Round 5, finding 18."""
    cloud, local_id, cloud_id = _notes_adoption_review()
    _interrupted_adoption(cloud, local_id, cloud_id)
    ObservationDB.update_observation(local_id, notes="B")
    real = cloud_sync.get_conflict_detail

    def with_statistics(*args, **kwargs):
        detail = real(*args, **kwargs)
        detail["derived_statistics"] = {"status": "diagnostic_without_measurements"}
        return detail

    monkeypatch.setattr(cloud_sync, "get_conflict_detail", with_statistics)
    manual, errors = cloud_sync.finalize_sync_candidates(cloud.client(), [{"local_id": local_id, "cloud_id": cloud_id}])
    assert [m["local_id"] for m in manual] == [local_id]
    assert cloud_sync._adoption_review_open(local_id)


def test_an_adoption_resolution_without_a_guess_choice_keeps_the_guess_review(two_desktops):
    """Round 5, finding 19."""
    cloud = MarkerCloud()
    local_id = _create(notes="A", species_guess="desktop guess")
    cloud.timeout_after_next_insert = True
    cloud.after_insert = lambda row: cloud.edit_elsewhere(row["id"], notes="B", species_guess="web guess")
    _push(cloud.client())
    [row] = cloud.rows_for()
    client = cloud.client()
    detail = cloud_sync.get_conflict_detail(client, local_id, str(row["id"]))
    result = cloud_sync.resolve_conflict_plan(client, local_id, cloud_id=str(row["id"]), plan={
        "baseline": detail["plan_baseline"], "items": [{"kind": "field", "field": "notes", "choice": "cloud"}],
    })
    assert not result["settled"], result
