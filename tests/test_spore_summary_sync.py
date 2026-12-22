"""Tests for utils.spore_summary_sync (Stage D — cloud sync of structured
observation spore summaries)."""

from __future__ import annotations
from tests.sync_state_helpers import inventory_from_reads  # noqa: E402

import math
from datetime import datetime, timezone
from typing import Any

import pytest

from utils.spore_summary import compute_context_hash, build_context
from utils.spore_summary_sync import (
    STATUS_SKIP_NO_CLOUD_ID,
    STATUS_SKIP_TABLE_MISSING,
    STATUS_SYNCED,
    _SUMMARY_UPSERT_FIELDS,
    sync_observation_spore_summaries,
)

FIXED_COMPUTED_AT = datetime(2026, 7, 12, 12, 0, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Fake HTTP client — captures every REST call for assertions.
# ---------------------------------------------------------------------------


class FakeSummaryClient:
    get_observation_child_inventory = inventory_from_reads
    """A minimal duck-typed stand-in for SporelyCloudClient.

    Records every call and lets tests script GET responses and per-call
    exceptions.
    """

    def __init__(self, user_id: str = "user-abc"):
        self.user_id = user_id
        self.calls: list[tuple[str, str, Any]] = []  # (method, path, payload)
        self.get_responses: list[list[dict]] = []    # popped in order
        self.raise_on: list[tuple[str, str, Exception]] = []  # (method, contains, exc)
        self._post_counter = 0

    def _maybe_raise(self, method: str, path: str) -> None:
        for i, (m, needle, exc) in enumerate(self.raise_on):
            if m == method and needle in path:
                self.raise_on.pop(i)
                raise exc

    def _get(self, path: str) -> list:
        self.calls.append(("GET", path, None))
        self._maybe_raise("GET", path)
        if self.get_responses:
            return self.get_responses.pop(0)
        return []

    def _post(self, path: str, payload: Any, **_write_kw) -> list:
        self.calls.append(("POST", path, payload))
        self._maybe_raise("POST", path)
        self._post_counter += 1
        # POST returns a list of row(s) with generated ids; the caller in
        # this stage does not use the return value, but keep the shape
        # consistent with SporelyCloudClient._post().
        return [{"id": 1000 + self._post_counter}]

    def _patch(self, path: str, payload: dict, **_write_kw) -> None:
        self.calls.append(("PATCH", path, payload))
        self._maybe_raise("PATCH", path)

    def _delete(self, path: str, **_write_kw) -> None:
        self.calls.append(("DELETE", path, None))
        self._maybe_raise("DELETE", path)


def _pair(length, width, **image_ctx):
    row = {"length_um": length, "width_um": width, "measurement_type": "manual"}
    row.update(image_ctx)
    return row


def _table_missing_error() -> Exception:
    # Matches the string shape PostgREST returns when the target relation
    # is missing (see _is_missing_table_error).
    return Exception(
        "GET observation_spore_summaries?...: {\"code\":\"PGRST205\","
        "\"message\":\"Could not find the table 'public.observation_spore_summaries'\"}"
    )


# ---------------------------------------------------------------------------
# Remote observation id + user_id
# ---------------------------------------------------------------------------


def test_upsert_payload_uses_remote_observation_id_not_local():
    """Even when compute is misused with the local id, the sync layer
    must stamp the remote observation id into every payload."""
    client = FakeSummaryClient(user_id="user-abc")
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=999,
        remote_observation_id=42,
        user_id="user-abc",
        load_measurements=lambda _: [_pair(10.0, 5.0), _pair(12.0, 6.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["status"] == STATUS_SYNCED
    posts = [(p, payload) for method, p, payload in client.calls if method == "POST"]
    assert len(posts) == 1
    _, payload = posts[0]
    assert payload["observation_id"] == 42
    assert payload["observation_id"] != 999
    assert payload["user_id"] == "user-abc"


def test_source_app_version_passes_through():
    client = FakeSummaryClient()
    sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        source_app_version="0.9.6",
        load_measurements=lambda _: [_pair(10.0, 5.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    post_payload = next(p for m, _, p in client.calls if m == "POST")
    assert post_payload["source_app"] == "sporely-py"
    assert post_payload["source_app_version"] == "0.9.6"
    assert post_payload["stats_version"] == 1


def test_upsert_payload_contains_every_stage_b_column():
    client = FakeSummaryClient()
    sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [_pair(10.0, 5.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    post_payload = next(p for m, _, p in client.calls if m == "POST")
    assert set(post_payload.keys()) == set(_SUMMARY_UPSERT_FIELDS)


# ---------------------------------------------------------------------------
# Insert / update / delete against existing remote state
# ---------------------------------------------------------------------------


def test_no_existing_remote_rows_produces_insert_only():
    client = FakeSummaryClient()
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [
            _pair(10.0, 5.0, mount_medium="KOH"),
            _pair(11.0, 5.5, mount_medium="Water"),
        ],
        computed_at=FIXED_COMPUTED_AT,
    )
    posts = [c for c in client.calls if c[0] == "POST"]
    patches = [c for c in client.calls if c[0] == "PATCH"]
    deletes = [c for c in client.calls if c[0] == "DELETE"]
    assert len(posts) == 2
    assert len(patches) == 0
    assert len(deletes) == 0
    assert result == {
        "status": STATUS_SYNCED,
        "inserted": 2,
        "updated": 0,
        "unchanged": 0,
        "deleted": 0,
        "total_local": 2,
    }


def test_existing_remote_context_is_patched_not_reinserted():
    koh_hash = compute_context_hash(build_context(mount_reagent="koh"))
    client = FakeSummaryClient()
    client.get_responses = [
        [{"id": 555, "context_hash": koh_hash}]
    ]
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [_pair(10.0, 5.0, mount_medium="KOH")],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["inserted"] == 0
    assert result["updated"] == 1
    assert result["deleted"] == 0
    patches = [c for c in client.calls if c[0] == "PATCH"]
    assert len(patches) == 1
    patch_path, patch_payload = patches[0][1], patches[0][2]
    assert "id=eq.555" in patch_path
    assert patch_payload["context_hash"] == koh_hash


def test_stale_remote_context_is_deleted_after_upsert():
    """A context that used to exist in the cloud but is no longer in the
    local computed set must be DELETEd."""
    koh_hash = compute_context_hash(build_context(mount_reagent="koh"))
    water_hash = compute_context_hash(build_context(mount_reagent="water"))
    client = FakeSummaryClient()
    client.get_responses = [[
        {"id": 111, "context_hash": koh_hash},
        {"id": 222, "context_hash": water_hash},
    ]]
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        # Only KOH remains locally; Water context is stale.
        load_measurements=lambda _: [_pair(10.0, 5.0, mount_medium="KOH")],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["updated"] == 1
    assert result["inserted"] == 0
    assert result["deleted"] == 1
    delete_paths = [path for m, path, _ in client.calls if m == "DELETE"]
    assert delete_paths == ["observation_spore_summaries?id=eq.222"]


def test_empty_local_summaries_deletes_all_remote_rows():
    """No local measurements -> every remote summary row for this
    observation must be removed."""
    hash_a = "a" * 64
    hash_b = "b" * 64
    client = FakeSummaryClient()
    client.get_responses = [[
        {"id": 10, "context_hash": hash_a},
        {"id": 20, "context_hash": hash_b},
    ]]
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["total_local"] == 0
    assert result["deleted"] == 2
    assert result["inserted"] == 0
    assert result["updated"] == 0
    delete_paths = sorted(path for m, path, _ in client.calls if m == "DELETE")
    assert delete_paths == [
        "observation_spore_summaries?id=eq.10",
        "observation_spore_summaries?id=eq.20",
    ]


# ---------------------------------------------------------------------------
# Multiple contexts / null-context row
# ---------------------------------------------------------------------------


def test_multiple_contexts_produce_multiple_upsert_rows():
    client = FakeSummaryClient()
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [
            _pair(10.0, 5.0, mount_medium="KOH", contrast="DIC"),
            _pair(11.0, 5.5, mount_medium="Water", contrast="BF"),
            _pair(12.0, 6.0, mount_medium="Water", contrast="BF"),
        ],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["inserted"] == 2
    posts = [payload for m, _, payload in client.calls if m == "POST"]
    contexts = {(p["mount_reagent"], p["contrast_method"]) for p in posts}
    assert contexts == {("koh", "dic"), ("water", "bf")}


def test_null_context_row_syncs_correctly():
    client = FakeSummaryClient()
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [_pair(10.0, 5.0), _pair(12.0, 6.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["inserted"] == 1
    payload = next(p for m, _, p in client.calls if m == "POST")
    assert payload["mount_reagent"] is None
    assert payload["stain_reagent"] is None
    assert payload["contrast_method"] is None
    assert payload["sample_type"] is None
    assert payload["measurement_type"] == "spore"
    assert payload["context_hash"] == compute_context_hash(build_context())


# ---------------------------------------------------------------------------
# Missing table compatibility skip
# ---------------------------------------------------------------------------


def test_missing_table_error_on_get_returns_skip_status():
    client = FakeSummaryClient()
    client.raise_on = [("GET", "observation_spore_summaries", _table_missing_error())]
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [_pair(10.0, 5.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["status"] == STATUS_SKIP_TABLE_MISSING
    # No POST/PATCH/DELETE should have run.
    assert not any(c[0] in ("POST", "PATCH", "DELETE") for c in client.calls)


def test_missing_table_error_on_post_returns_skip_status():
    client = FakeSummaryClient()
    client.raise_on = [("POST", "observation_spore_summaries", _table_missing_error())]
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=lambda _: [_pair(10.0, 5.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["status"] == STATUS_SKIP_TABLE_MISSING


def test_unrelated_supabase_error_propagates():
    class FakeAuthError(Exception):
        pass

    client = FakeSummaryClient()
    client.raise_on = [("GET", "observation_spore_summaries", FakeAuthError("401 unauthorized"))]
    with pytest.raises(FakeAuthError):
        sync_observation_spore_summaries(
            client,
            local_observation_id=1,
            remote_observation_id=7,
            user_id="user-abc",
            load_measurements=lambda _: [_pair(10.0, 5.0)],
            computed_at=FIXED_COMPUTED_AT,
        )


# ---------------------------------------------------------------------------
# Idempotence
# ---------------------------------------------------------------------------


def test_sync_is_fully_idempotent_when_remote_matches_computed_payload():
    """True idempotence: after the first run inserts, a second run with
    the same input AND a remote row already carrying every material
    column from the first run's payload MUST produce zero POSTs, zero
    PATCHes, zero DELETEs. Only the initial GET is spent."""
    load = lambda _: [_pair(10.0, 5.0), _pair(11.0, 5.5)]

    # First run: no existing remote rows -> one INSERT.
    client_a = FakeSummaryClient()
    result_a = sync_observation_spore_summaries(
        client_a,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result_a["inserted"] == 1
    assert result_a["updated"] == 0
    assert result_a["unchanged"] == 0
    assert result_a["deleted"] == 0
    inserted_payload = next(p for m, _, p in client_a.calls if m == "POST")

    # Second run: remote already has the row with every material column
    # matching what the writer will compute. Assign an id and keep the
    # first run's computed_at — a stable timestamp we can also assert
    # does NOT move.
    stable_computed_at = "2026-07-01T00:00:00+00:00"
    remote_row = {"id": 999, **inserted_payload, "computed_at": stable_computed_at}

    client_b = FakeSummaryClient()
    client_b.get_responses = [[remote_row]]
    result_b = sync_observation_spore_summaries(
        client_b,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result_b["inserted"] == 0
    assert result_b["updated"] == 0
    assert result_b["unchanged"] == 1
    assert result_b["deleted"] == 0
    assert not any(m in ("POST", "PATCH", "DELETE") for m, _, _ in client_b.calls)


def test_sync_patches_when_material_column_differs():
    """When the remote row's material data drifts from the local
    computed payload (e.g. after a writer semantic change bumped
    `stats_version`), the writer MUST PATCH rather than leave stale
    data in place. Tests the material-comparison decision."""
    load = lambda _: [_pair(10.0, 5.0), _pair(11.0, 5.5)]

    # First run to build the reference payload.
    client_seed = FakeSummaryClient()
    sync_observation_spore_summaries(
        client_seed,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    seed_payload = next(p for m, _, p in client_seed.calls if m == "POST")

    # Remote row differs by ONE material field (stats_version bumped).
    remote_row = {"id": 999, **seed_payload, "stats_version": 42}
    client_b = FakeSummaryClient()
    client_b.get_responses = [[remote_row]]
    result_b = sync_observation_spore_summaries(
        client_b,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result_b["updated"] == 1
    assert result_b["unchanged"] == 0
    assert result_b["inserted"] == 0
    patch_paths = [path for m, path, _ in client_b.calls if m == "PATCH"]
    assert patch_paths == ["observation_spore_summaries?id=eq.999"]


def test_float_material_field_equal_absorbs_postgrest_roundtrip_noise():
    """Real values captured from `SPORE_SUMMARY_DIFF_DEBUG=1` in the
    field. PG double-precision <-> JSON round-trip drops or gains a
    trailing bit at ~1e-15 magnitude. Material comparison MUST return
    True for these — they are not measurement changes, just IEEE-754
    formatting noise."""
    from utils.spore_summary_sync import _material_field_equal

    # length_min_um regression case.
    assert _material_field_equal(
        "length_min_um",
        4.63386615453041,       # remote (PostgREST-returned)
        4.633866154530411,      # payload (locally-computed)
    ) is True

    # length_p05_um regression case.
    assert _material_field_equal(
        "length_p05_um",
        6.0911206428518,        # remote
        6.091120642851802,      # payload
    ) is True

    # q_min regression case.
    assert _material_field_equal(
        "q_min",
        1.62274339104208,       # remote
        1.622743391042079,      # payload
    ) is True

    # Symmetric — the reverse order still matches.
    assert _material_field_equal(
        "length_p05_um", 6.091120642851802, 6.0911206428518,
    ) is True


def test_float_material_field_equal_still_patches_meaningful_drift():
    """The tolerance is 1e-12 — well below biological/display
    precision. Any real change (µm to the 4th decimal, Q to the 3rd)
    is still a mismatch that MUST trigger a PATCH."""
    from utils.spore_summary_sync import _material_field_equal

    # 1e-5 drift on a length mean — well above tolerance.
    assert _material_field_equal(
        "length_mean_um", 10.0, 10.00001,
    ) is False

    # 1e-3 drift on Q — well above tolerance.
    assert _material_field_equal(
        "q_mean", 2.0, 2.001,
    ) is False

    # Zero versus tolerance boundary: 1e-11 IS above the 1e-12
    # absolute tolerance, so it must patch.
    assert _material_field_equal(
        "width_mean_um", 0.0, 1e-11,
    ) is False


def test_float_material_field_equal_edge_cases():
    """None handling and NaN handling. NaN in both sides is treated as
    equal for material-diff purposes — a stored NaN column should not
    trigger a PATCH on every sync just because IEEE-754 says NaN != NaN."""
    from utils.spore_summary_sync import _material_field_equal
    import math

    assert _material_field_equal("length_mean_um", None, None) is True
    assert _material_field_equal("length_mean_um", None, 1.0) is False
    assert _material_field_equal("length_mean_um", 1.0, None) is False
    assert _material_field_equal("length_mean_um", float("nan"), float("nan")) is True
    assert _material_field_equal("length_mean_um", float("nan"), 1.0) is False
    assert _material_field_equal("length_mean_um", 1.0, float("nan")) is False


def test_sync_skips_patch_when_remote_differs_only_by_float_roundtrip_noise():
    """End-to-end: build the exact scenario that produced the field
    regression. Local writer computes `length_min_um = 4.633866154530411`
    but the remote row (from a prior sync) carries `4.63386615453041`
    (missing trailing digit — a PG double-precision serialization
    artifact). Second sync must NOT PATCH — every material float
    comparison is now tolerance-aware.
    """
    load = lambda _: [_pair(10.0, 5.0), _pair(11.0, 5.5), _pair(12.0, 6.0)]

    # Seed a payload once so we know its exact material shape.
    client_seed = FakeSummaryClient()
    sync_observation_spore_summaries(
        client_seed,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    seed_payload = next(p for m, _, p in client_seed.calls if m == "POST")

    # Simulate PG round-trip noise: mutate a handful of float columns
    # on the remote row by ~1e-15. These are within the tolerance
    # threshold and must be treated as unchanged.
    def _bit_noisy(value: float) -> float:
        # Add or subtract a bit at the LSB of the mantissa. abs(delta)
        # ends up around 1e-15 for typical spore µm magnitudes — the
        # exact class of drift the field log captured.
        return math.nextafter(value, math.inf)

    remote_row = {
        "id": 999,
        **seed_payload,
        "length_min_um": _bit_noisy(seed_payload["length_min_um"]),
        "length_p05_um": _bit_noisy(seed_payload["length_p05_um"]),
        "length_mean_um": _bit_noisy(seed_payload["length_mean_um"]),
        "q_min": _bit_noisy(seed_payload["q_min"]),
        "q_mean": _bit_noisy(seed_payload["q_mean"]),
        "computed_at": "2026-07-01T00:00:00+00:00",
    }
    # Sanity: the noisy floats really differ at the bit level.
    assert remote_row["length_min_um"] != seed_payload["length_min_um"]
    assert remote_row["q_mean"] != seed_payload["q_mean"]

    client = FakeSummaryClient()
    client.get_responses = [[remote_row]]
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["unchanged"] == 1
    assert result["updated"] == 0
    assert result["inserted"] == 0
    assert result["deleted"] == 0
    assert not any(m in ("POST", "PATCH", "DELETE") for m, _, _ in client.calls)


def test_context_json_comparison_is_structural_not_string():
    """`context_json` is jsonb on the server side. PostgREST usually
    returns it as an already-parsed Python dict, but a serializer /
    proxy could return it as a raw JSON string with keys in a
    different order than the local writer emits. Comparison MUST be
    structural so that:
      * dict-vs-dict with reordered keys → equal (Python dict `==`
        is already order-insensitive; this locks it in);
      * str-vs-dict with different serialization key order → equal
        (helper json.loads the string side);
      * str-vs-str with different key orders → equal;
      * a genuinely different value (extra key, wrong value) → not
        equal.
    """
    from utils.spore_summary_sync import _material_field_equal

    remote_dict = {
        "measurement_type": "spore", "sample_type": "fresh",
        "mount_reagent": "koh", "stain_reagent": None, "contrast_method": "dic",
    }
    payload_dict = {
        "contrast_method": "dic", "sample_type": "fresh",
        "measurement_type": "spore", "mount_reagent": "koh",
        "stain_reagent": None,
    }
    assert _material_field_equal("context_json", remote_dict, payload_dict) is True

    # Remote returned as a JSON string, in an alphabetical key order
    # that differs from CONTEXT_KEYS. This is the exact case that
    # produced false PATCHes before the structural-comparison fix.
    remote_str_reordered = (
        '{"contrast_method":"dic","measurement_type":"spore",'
        '"mount_reagent":"koh","sample_type":"fresh","stain_reagent":null}'
    )
    assert _material_field_equal(
        "context_json", remote_str_reordered, payload_dict,
    ) is True

    # Both sides serialized, both with different key orderings.
    payload_str = (
        '{"measurement_type":"spore","sample_type":"fresh",'
        '"mount_reagent":"koh","stain_reagent":null,"contrast_method":"dic"}'
    )
    assert _material_field_equal(
        "context_json", remote_str_reordered, payload_str,
    ) is True

    # Extra key on remote — genuinely different, should NOT match.
    remote_extra = dict(remote_dict, note="extra")
    assert _material_field_equal(
        "context_json", remote_extra, payload_dict,
    ) is False

    # Value drift — genuinely different, should NOT match.
    remote_wrong_value = dict(remote_dict, mount_reagent="water")
    assert _material_field_equal(
        "context_json", remote_wrong_value, payload_dict,
    ) is False

    # None-vs-None still equal; None-vs-dict still not equal.
    assert _material_field_equal("context_json", None, None) is True
    assert _material_field_equal("context_json", None, payload_dict) is False

    # A malformed JSON string falls back to raw equality — better to
    # PATCH than silently accept a corrupted remote row.
    assert _material_field_equal(
        "context_json", "{not json", payload_dict,
    ) is False


def test_sync_skips_patch_when_remote_context_json_serialization_order_differs():
    """End-to-end: writer sends the same computed summary as before,
    but the remote row's `context_json` was persisted with a different
    key order (server-side JSON canonicalization / storage engine
    choice). The writer must recognize the structural match and skip
    the PATCH."""
    load = lambda _: [_pair(10.0, 5.0), _pair(11.0, 5.5)]

    # Seed a payload to know the exact material shape.
    client_seed = FakeSummaryClient()
    sync_observation_spore_summaries(
        client_seed,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    seed_payload = next(p for m, _, p in client_seed.calls if m == "POST")
    canonical_context = seed_payload["context_json"]

    # Reorder the context_json keys — same content, different insertion
    # order — and stash the whole row as remote state.
    reordered_context = {
        "contrast_method": canonical_context.get("contrast_method"),
        "sample_type": canonical_context.get("sample_type"),
        "measurement_type": canonical_context.get("measurement_type"),
        "stain_reagent": canonical_context.get("stain_reagent"),
        "mount_reagent": canonical_context.get("mount_reagent"),
    }
    stable_computed_at = "2026-07-01T00:00:00+00:00"
    remote_row = {
        "id": 88,
        **seed_payload,
        "context_json": reordered_context,
        "computed_at": stable_computed_at,
    }

    client = FakeSummaryClient()
    client.get_responses = [[remote_row]]
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["unchanged"] == 1
    assert result["updated"] == 0
    assert result["inserted"] == 0
    assert result["deleted"] == 0
    assert not any(m in ("POST", "PATCH", "DELETE") for m, _, _ in client.calls)


def test_sync_skips_patch_when_only_source_app_version_would_change():
    """A desktop-client version bump alone must NOT rewrite existing
    rows. `source_app` / `source_app_version` are provenance stamps,
    not data-content signals — a 0.9.6 → 0.9.7 upgrade with no
    measurement change must produce zero PATCHes and preserve the
    row's original `computed_at`/`updated_at` from whichever earlier
    version wrote it."""
    load = lambda _: [_pair(10.0, 5.0), _pair(11.0, 5.5)]

    # Seed payload with the "old" desktop version.
    client_seed = FakeSummaryClient()
    sync_observation_spore_summaries(
        client_seed,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        source_app_version="0.9.6",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    seed_payload = next(p for m, _, p in client_seed.calls if m == "POST")
    assert seed_payload["source_app_version"] == "0.9.6"

    # Remote reflects the seeded state exactly (stamped by 0.9.6).
    stable_computed_at = "2026-07-01T00:00:00+00:00"
    remote_row = {"id": 77, **seed_payload, "computed_at": stable_computed_at}

    # Second run: same measurements, same context — but the desktop
    # client has been upgraded to 0.9.7. The writer sends a payload
    # stamped 0.9.7. Material comparison must ignore the version bump
    # and skip the PATCH entirely.
    client_after_upgrade = FakeSummaryClient()
    client_after_upgrade.get_responses = [[remote_row]]
    result = sync_observation_spore_summaries(
        client_after_upgrade,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        source_app_version="0.9.7",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["updated"] == 0
    assert result["unchanged"] == 1
    assert result["inserted"] == 0
    assert result["deleted"] == 0
    assert not any(m in ("POST", "PATCH", "DELETE") for m, _, _ in client_after_upgrade.calls)


def test_sync_skips_patch_when_only_computed_at_would_change():
    """A locally-fresh `computed_at` on every run must not by itself
    trigger a PATCH — `computed_at` is intentionally excluded from
    material-column comparison so back-to-back syncs don't flap the
    Stage B updated_at trigger for zero-value-change reasons."""
    load = lambda _: [_pair(10.0, 5.0)]

    # Seed payload once.
    client_seed = FakeSummaryClient()
    sync_observation_spore_summaries(
        client_seed,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=FIXED_COMPUTED_AT,
    )
    seed_payload = next(p for m, _, p in client_seed.calls if m == "POST")

    # Remote has a stale computed_at; everything else matches.
    remote_row = {"id": 42, **seed_payload, "computed_at": "1999-01-01T00:00:00+00:00"}
    client = FakeSummaryClient()
    client.get_responses = [[remote_row]]

    # Second run passes a NEW computed_at — production writer uses
    # datetime.now() every call. The writer must still recognize the
    # material data is identical and skip the PATCH.
    later = datetime(2030, 1, 1, tzinfo=timezone.utc)
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="user-abc",
        load_measurements=load,
        computed_at=later,
    )
    assert result["updated"] == 0
    assert result["unchanged"] == 1
    assert not any(m in ("POST", "PATCH", "DELETE") for m, _, _ in client.calls)


# ---------------------------------------------------------------------------
# Edge cases: bad ids
# ---------------------------------------------------------------------------


def test_missing_remote_observation_id_returns_skip():
    client = FakeSummaryClient()
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id="",
        user_id="user-abc",
        load_measurements=lambda _: [_pair(10.0, 5.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["status"] == STATUS_SKIP_NO_CLOUD_ID
    assert client.calls == []


def test_missing_user_id_returns_skip():
    client = FakeSummaryClient(user_id="")
    result = sync_observation_spore_summaries(
        client,
        local_observation_id=1,
        remote_observation_id=7,
        user_id="",
        load_measurements=lambda _: [_pair(10.0, 5.0)],
        computed_at=FIXED_COMPUTED_AT,
    )
    assert result["status"] == STATUS_SKIP_NO_CLOUD_ID
    assert client.calls == []


# ---------------------------------------------------------------------------
# Measurement reconciliation — Problem B from the field report.
#
# Some observations were synced before Stage D landed, then had local
# spore measurements added / re-imported without going dirty. Their
# public.spore_measurements rows lag behind. The summary writer counts
# LOCAL measurements, so a summary row can advertise n_paired = 29
# while the cloud raw table only exposes 20. Fix: reconciliation pass
# that catches up raw measurements for synced observations.
# ---------------------------------------------------------------------------


def _install_measurement_reconcile_stubs(monkeypatch, fixture_rows):
    """Build a minimal in-memory SQLite fixture keyed for the
    measurement reconciliation query.

    `fixture_rows` is a list of tuples:
        (obs_local_id, obs_cloud_id, image_cloud_id, measurement_cloud_id,
         image_type, tombstone_cloud_id)
    where `image_type` defaults to `'microscope'` and
    `tombstone_cloud_id` (when non-None) inserts a row into
    `image_tombstones` matching that cloud image id — mirroring the
    push-side tombstone filter. Any string value can be replaced with
    None or ''. A single tuple corresponds to one image row + one
    spore_measurement row (+ optional tombstone).
    """
    from utils import cloud_sync as cs

    monkeypatch.setattr(cs, "is_cloud_auth_error", lambda exc: False)
    monkeypatch.setattr(cs, "is_cloud_temporary_unavailable_error", lambda exc: False)
    monkeypatch.setattr(cs, "_push_spore_mosaic_for_observation", lambda *a, **kw: None)

    import sqlite3
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE observations (id INTEGER, cloud_id TEXT);
        CREATE TABLE images (id INTEGER, observation_id INTEGER, cloud_id TEXT, image_type TEXT);
        CREATE TABLE spore_measurements (id INTEGER, image_id INTEGER, cloud_id TEXT);
        CREATE TABLE image_tombstones (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            deleted_cloud_id TEXT NOT NULL,
            deleted_at TEXT DEFAULT ''
        );
        """
    )
    obs_seen: set[int] = set()
    image_seq = 1
    meas_seq = 1
    for row in fixture_rows:
        # Backwards-compat: accept 4-tuple (defaults to microscope, no tombstone).
        if len(row) == 4:
            obs_local_id, obs_cloud_id, image_cloud_id, measurement_cloud_id = row
            image_type = "microscope"
            tombstone_cloud_id = None
        elif len(row) == 5:
            (obs_local_id, obs_cloud_id, image_cloud_id, measurement_cloud_id, image_type) = row
            tombstone_cloud_id = None
        else:
            (obs_local_id, obs_cloud_id, image_cloud_id, measurement_cloud_id, image_type,
             tombstone_cloud_id) = row
        if obs_local_id not in obs_seen:
            cur.execute("INSERT INTO observations VALUES (?, ?)", (obs_local_id, obs_cloud_id))
            obs_seen.add(obs_local_id)
        cur.execute(
            "INSERT INTO images VALUES (?, ?, ?, ?)",
            (image_seq, obs_local_id, image_cloud_id, image_type),
        )
        cur.execute(
            "INSERT INTO spore_measurements VALUES (?, ?, ?)",
            (meas_seq, image_seq, measurement_cloud_id),
        )
        if tombstone_cloud_id:
            cur.execute(
                "INSERT INTO image_tombstones (deleted_cloud_id) VALUES (?)",
                (tombstone_cloud_id,),
            )
        image_seq += 1
        meas_seq += 1
    conn.commit()

    class _KeepAliveConnection:
        def __init__(self, real):
            self._real = real
            self.row_factory = real.row_factory

        def cursor(self, *a, **k):
            return self._real.cursor(*a, **k)

        def close(self):
            return None

        def __getattr__(self, name):
            return getattr(self._real, name)

    monkeypatch.setattr(cs, "get_connection", lambda: _KeepAliveConnection(conn))
    return conn


def test_measurement_reconcile_backfills_synced_observation_with_missing_cloud_ids(monkeypatch):
    """The obs 733 scenario: observation is synced (cloud_id set), its
    image is synced (cloud_id set), but some local spore_measurements
    have `cloud_id IS NULL` because the measurement push loop was
    skipped when the observation went clean. Reconciliation must call
    the measurement push (``child_reconcile``) for that observation exactly
    once."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            # obs 42: one measurement has cloud_id, one doesn't -> needs backfill.
            (42, "cloud-obs-733", "cloud-image-a", "cloud-meas-1"),
            (42, "cloud-obs-733", "cloud-image-a", None),
            # obs 43: every measurement is already synced -> should be skipped.
            (43, "cloud-obs-746", "cloud-image-b", "cloud-meas-3"),
        ],
    )

    push_calls: list[int] = []
    monkeypatch.setattr(
        cs, "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )

    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 1, "attempted": 1}
    assert push_calls == [42]


def test_measurement_reconcile_is_noop_when_all_measurements_have_cloud_ids(monkeypatch, capsys):
    """Steady state: every local measurement carries a cloud_id. The
    reconciliation query returns zero candidates and the writer never
    runs."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", "cloud-image-a", "cloud-meas-1"),
            (42, "cloud-obs-1", "cloud-image-a", "cloud-meas-2"),
        ],
    )
    push_calls: list[int] = []
    monkeypatch.setattr(
        cs, "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )
    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

        def _get(self, path):
            if path.startswith("spore_measurements?"):
                return [{"id": "cloud-meas-1"}, {"id": "cloud-meas-2"}]
            if path.startswith("observation_images?"):
                return [{"id": "cloud-image-a", "deleted_at": None, "purged_at": None}]
            raise AssertionError(path)

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 0, "attempted": 0}
    assert push_calls == []
    output = capsys.readouterr().out
    assert "spore measurement reconciliation: local candidate scan complete eligible_rows=2" in output
    assert "stamped measurement verification complete ids=2 requests=1 rows=2" in output
    assert "cloud image verification complete ids=1 requests=1 rows=1" in output
    assert "spore measurement reconciliation: complete candidates=0 attempted=0" in output


def test_measurement_reconcile_fast_path_skips_stamped_remote_verification(monkeypatch, capsys):
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", "cloud-image-a", "cloud-meas-1"),
            (42, "cloud-obs-1", "cloud-image-a", "cloud-meas-2"),
        ],
    )

    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

        def _get(self, path):
            raise AssertionError(f"fast path must not verify stamped ids: {path}")

    counters = cs._reconcile_missing_spore_measurements(
        _FakeClient(),
        [],
        verify_stamped_remote=False,
    )

    assert counters == {"candidates": 0, "attempted": 0}
    assert "stamped remote verification skipped ids=2" in capsys.readouterr().out


def test_measurement_reconcile_fast_path_still_repairs_unstamped_measurements(monkeypatch):
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", "cloud-image-a", None),
        ],
    )
    push_calls: list[int] = []
    monkeypatch.setattr(
        cs,
        "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )

    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

        def _get(self, path):
            raise AssertionError(f"fast path must not verify stamped ids: {path}")

    counters = cs._reconcile_missing_spore_measurements(
        _FakeClient(),
        [],
        verify_stamped_remote=False,
    )

    assert counters == {"candidates": 1, "attempted": 1}
    assert push_calls == [42]


def test_measurement_reconcile_repairs_stale_local_cloud_ids(monkeypatch):
    """A local cloud_id is not proof that the remote row still exists."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", "cloud-image-a", "cloud-meas-missing"),
            (43, "cloud-obs-2", "cloud-image-b", "cloud-meas-present"),
        ],
    )
    push_calls: list[int] = []
    monkeypatch.setattr(
        cs, "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )

    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

        def _get(self, path):
            if path.startswith("spore_measurements?"):
                return [{"id": "cloud-meas-present"}]
            if path.startswith("observation_images?"):
                return []
            raise AssertionError(path)

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 1, "attempted": 1}
    assert push_calls == [42]


def test_measurement_reconcile_restores_soft_deleted_parent_image(monkeypatch):
    """Measurements under a soft-deleted image are invisible publicly."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", "cloud-image-deleted", "cloud-meas-present"),
        ],
    )
    push_calls: list[int] = []
    patch_calls: list[tuple[str, dict]] = []
    monkeypatch.setattr(
        cs, "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )

    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

        def _get(self, path):
            if path.startswith("spore_measurements?"):
                return [{"id": "cloud-meas-present"}]
            if path.startswith("observation_images?"):
                return [{
                    "id": "cloud-image-deleted",
                    "deleted_at": "2026-06-29T13:01:33+00:00",
                    "purged_at": None,
                }]
            raise AssertionError(path)

    # S4b: the restore is a child write (an operation record under the
    # review lock and the privacy hold): reconcile_child.restore_photo_row.
    monkeypatch.setattr(cs, "restore_photo_row",
                        lambda client, local_id, obs_cloud_id, cloud_id: patch_calls.append(
                            (local_id, obs_cloud_id, cloud_id)))
    monkeypatch.setattr(cs, "run_jobs", lambda *a, **k: {})

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 1, "attempted": 1}
    assert patch_calls == [(42, "cloud-obs-1", "cloud-image-deleted")]
    assert push_calls == [42]


def test_measurement_reconcile_rebuilds_mosaic_after_raw_repair(monkeypatch):
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-706", "cloud-image-a", None),
        ],
    )
    order: list[tuple] = []
    monkeypatch.setattr(
        cs,
        "push_observation_measurements",
        lambda client, local_id: order.append(("measurements", local_id)),
    )
    monkeypatch.setattr(cs, "run_jobs", lambda client, local_id, **k: order.append(("jobs", local_id)))

    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 1, "attempted": 1}
    assert order == [
        ("measurements", 42),
        ("jobs", 42),
    ]


def test_measurement_reconcile_skips_when_image_has_no_cloud_id(monkeypatch):
    """A local image whose parent hasn't itself been synced (no
    `images.cloud_id`) cannot have its measurements pushed yet — the
    measurement writer requires the parent image cloud_id. Skip
    reconciliation for such rows; the image sync step will handle them
    when that observation goes dirty."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", None, None),  # neither image nor measurement synced.
        ],
    )
    push_calls: list[int] = []
    monkeypatch.setattr(
        cs, "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )
    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 0, "attempted": 0}
    assert push_calls == []


def test_measurement_reconcile_records_per_observation_errors(monkeypatch):
    """When the measurement push (``child_reconcile``) raises a non-auth /
    non-temporary error for a specific observation, the reconciliation
    pass records it in `errors` and does NOT re-dirty the observation
    (D5=b: backfill failures are reported, not retried via dirty)."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", "cloud-image-a", None),
        ],
    )

    def _boom(client, local_id):
        raise RuntimeError("boom")

    dirty_calls: list[int] = []
    monkeypatch.setattr(cs, "push_observation_measurements", _boom)
    def _fake_dirty(local_id: int) -> None:
        dirty_calls.append(int(local_id))

    monkeypatch.setattr(cs, "mark_observation_dirty", _fake_dirty)

    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

    errors: list[str] = []
    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), errors)
    assert counters == {"candidates": 1, "attempted": 1}
    assert len(errors) == 1
    assert "obs 42" in errors[0]
    assert "measurement reconciliation failed" in errors[0]
    assert dirty_calls == []


def test_measurement_reconcile_excludes_non_microscope_images(monkeypatch):
    """A local `spore_measurement` attached to a NON-microscope image
    is invisible to the measurement push (``child_reconcile``) (which filters
    `i.image_type = 'microscope'`). Reconciliation MUST also filter
    those out — otherwise the observation gets flagged as a candidate
    every sync but the push helper refuses to push its measurement,
    creating the infinite "measurements=22 pushed=22 next sync same
    22" loop reported in the field."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            # Non-microscope image with an unsynced measurement — MUST
            # be skipped by reconciliation.
            (42, "cloud-obs-1", "cloud-image-a", None, "field"),
            # Microscope image with a synced measurement — nothing to
            # reconcile.
            (42, "cloud-obs-1", "cloud-image-b", "cloud-meas-fine", "microscope"),
        ],
    )
    push_calls: list[int] = []
    monkeypatch.setattr(
        cs, "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )
    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 0, "attempted": 0}
    assert push_calls == []


def test_measurement_reconcile_excludes_tombstoned_images(monkeypatch):
    """the measurement push (``child_reconcile``) explicitly skips
    measurements whose parent image is in `image_tombstones`. The
    reconciliation query MUST mirror that — otherwise it flags the
    observation forever."""
    from utils import cloud_sync as cs

    _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            # Tombstoned microscope image with an unsynced measurement.
            (42, "cloud-obs-1", "cloud-image-tomb", None, "microscope", "cloud-image-tomb"),
        ],
    )
    push_calls: list[int] = []
    monkeypatch.setattr(
        cs, "push_observation_measurements",
        lambda client, local_id: push_calls.append(int(local_id)),
    )
    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

    counters = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters == {"candidates": 0, "attempted": 0}
    assert push_calls == []


def test_measurement_reconcile_is_idempotent_after_successful_push(monkeypatch):
    """The specific field regression: after a successful push,
    subsequent reconciliations must find zero candidates. Simulates
    push by having the fake helper stamp cloud_id on the seeded rows,
    then re-runs reconciliation and asserts zero candidates."""
    from utils import cloud_sync as cs

    conn = _install_measurement_reconcile_stubs(
        monkeypatch,
        fixture_rows=[
            (42, "cloud-obs-1", "cloud-image-a", None, "microscope"),
            (42, "cloud-obs-1", "cloud-image-a", None, "microscope"),
        ],
    )

    def _stamp_all_local_cloud_ids(client, local_id):
        # Emulate the measurement push (``child_reconcile``)'s
        # local-cloud-id stamping side effect.
        c = conn.cursor()
        c.execute(
            "UPDATE spore_measurements SET cloud_id = 'cloud-meas-' || id "
            "WHERE image_id IN (SELECT id FROM images WHERE observation_id = ?)",
            (local_id,),
        )
        conn.commit()

    monkeypatch.setattr(cs, "push_observation_measurements", _stamp_all_local_cloud_ids)
    class _FakeClient:
        get_observation_child_inventory = inventory_from_reads
        user_id = "user-x"

    counters_1 = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters_1 == {"candidates": 1, "attempted": 1}
    counters_2 = cs._reconcile_missing_spore_measurements(_FakeClient(), [])
    assert counters_2 == {"candidates": 0, "attempted": 0}
