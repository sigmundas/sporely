"""A fake of sporely-web's ``save_observation`` and ``settle_save_attempt``
(D1 migration ``20261214120000_save_observation_rpc``, D0 contract §3–§6).

Shared by the fake clouds of the sync tests. It operates on the fake's own
``observations`` rows, so a direct PATCH, a web edit and a save all see the
same data, and it keeps the server rules the desktop depends on:

- ``row_version``: 1 on INSERT, +1 on an UPDATE that changes a versioned
  column (``bump_row_version``; the fakes call it for every write path);
- the answers and their order (D0 §3.1): not_owner, replay, budget, version
  conflict, the assessment requirement, the point binding, the release
  decision, no_change, updated;
- receipts with fingerprints, replay envelopes and the abandoned marker;
- the owner-wide receipt budget (``budget_limit`` receipts per window;
  ``budget_reset()`` opens the next window), answered with HTTP 429;
- the identity actions with ``species_guess`` derivation and the two
  location operations with their geography effects.

It is not evidence of the database guarantees: those are sporely-web's
pgTAP tests (D1) and the isolated local stack (D3 integration check).
"""
from __future__ import annotations

import copy
import hashlib
import json

from utils.cloud_sync_impl.reconciliation.fields import (
    COLUMN_DISPOSITIONS,
    SCALAR_INPUT_COLUMNS,
    VERSIONED_COLUMNS,
)

_IDENTITY_COLUMNS = (
    "genus", "species", "common_name", "selected_sporely_taxon_id", "taxon_identity_state",
    "taxon_identity_source_system", "taxon_identity_namespace", "taxon_identity_external_id",
    "taxon_identity_raw_external_id",
)
_AI_GROUP = tuple(sorted(c for c in SCALAR_INPUT_COLUMNS if c.startswith("ai_selected_")))
_ASSESSMENT = ("red_list_category", "red_list_categories_json")
_IMAGE_EXCLUDED = frozenset(
    column for column, (disposition, _unit) in COLUMN_DISPOSITIONS.items()
    if disposition in {"server", "outside"}
)


def _same(a, b) -> bool:
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool):
        return float(a) == float(b)
    return a == b


_INSERT_NULL_DEFAULTS = (
    "selected_sporely_taxon_id", "taxon_identity_state", "taxon_identity_source_system",
    "taxon_identity_namespace", "taxon_identity_external_id", "taxon_identity_raw_external_id",
)


def bump_row_version(before: dict | None, after: dict) -> None:
    """The ``zzx_observations_row_version`` trigger, on a fake row in place.

    On INSERT it also gives the row the identity columns a real INSERT
    representation carries (NULL when not sent): a row read with them is
    a row whose identity is known."""
    if before is None:
        after["row_version"] = 1
        for column in _INSERT_NULL_DEFAULTS:
            after.setdefault(column, None)
        return
    changed = any(not _same(before.get(c), after.get(c)) for c in VERSIONED_COLUMNS)
    previous = int(before.get("row_version") or 1)
    after["row_version"] = previous + 1 if changed else previous


def _error(status: int, code: str, message: str, hint: str | None):
    return status, {"code": code, "message": message, "details": None, "hint": hint}, {}


def _canon(value):
    """The fingerprint's canonical form: numbers without trailing zeros."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        number = float(value)
        return int(number) if number.is_integer() else number
    if isinstance(value, dict):
        return {k: _canon(v) for k, v in sorted(value.items())}
    if isinstance(value, list):
        return [_canon(v) for v in value]
    return value


class SaveObservationServer:
    """The two RPCs over a fake's rows. ``rows()`` returns the live list of
    observation rows; ``now()`` the fake's timestamp."""

    def __init__(self, rows, now, *, user_id_key: str = "user_id"):
        self._rows = rows
        self._now = now
        self._user_key = user_id_key
        self.receipts: dict[tuple[str, str], dict] = {}
        self.budget_limit = 600
        self.budget_used: dict[str, int] = {}
        self.retry_after_seconds = 3600
        self.release_id = "release-1"
        #: Sporely taxon ids in the active release; ``None``: every id.
        self.release_taxa: set[int] | None = None
        self.calls: list[dict] = []
        #: Callables run with the row just before a save's UPDATE (a hook
        #: for a concurrent statement is not possible: the row is locked).
        self.after_update = None

    def budget_reset(self) -> None:
        self.budget_used.clear()

    # ── helpers ──────────────────────────────────────────────────────────
    def _row(self, user_id: str, observation_id) -> dict | None:
        for row in self._rows():
            if str(row.get("id")) == str(observation_id) and row.get(self._user_key) == user_id:
                return row
        return None

    def _budget_full(self, user_id: str) -> bool:
        return self.budget_used.get(user_id, 0) >= self.budget_limit

    def _rate_limited(self, reason: str):
        body = {"status": "rate_limited", "retry_after_seconds": self.retry_after_seconds, "reason": reason}
        return 429, body, {"Retry-After": str(self.retry_after_seconds)}

    def _record(self, user_id, mutation_id, observation_id, fingerprint, status, reason,
                outcome, release, version, image) -> None:
        self.receipts[(user_id, str(mutation_id))] = {
            "observation_id": str(observation_id), "fingerprint": fingerprint,
            "original_status": status, "original_reason": reason, "identity_outcome": outcome,
            "release_id": release, "acknowledged_row_version": version,
            "acknowledged_image": copy.deepcopy(image),
        }
        self.budget_used[user_id] = self.budget_used.get(user_id, 0) + 1

    @staticmethod
    def _original(receipt: dict) -> dict:
        original = {
            "status": receipt["original_status"], "reason": receipt["original_reason"],
            "identity_outcome": receipt["identity_outcome"], "release_id": receipt["release_id"],
            "acknowledged_row_version": receipt["acknowledged_row_version"],
        }
        if receipt.get("acknowledged_image") is not None:
            original["acknowledged_image"] = copy.deepcopy(receipt["acknowledged_image"])
        return original

    # ── input checks (D0 §3.1 step 2, a subset) ──────────────────────────
    @staticmethod
    def _changes_error(changes) -> str | None:
        if not isinstance(changes, dict):
            return "p_changes must be a JSON object"
        for key in changes:
            if key not in SCALAR_INPUT_COLUMNS:
                return f"{key} is not a scalar input"
        ai = [k for k in _AI_GROUP if k in changes]
        if ai and len(ai) != len(_AI_GROUP):
            return "the AI selection needs all five ai_selected_* columns or none"
        if (_ASSESSMENT[0] in changes) != (_ASSESSMENT[1] in changes):
            return "the assessment needs both members"
        date = changes.get("date")
        if date is not None and (not isinstance(date, str) or len(date) != 10):
            return "date must be YYYY-MM-DD"
        return None

    @staticmethod
    def _identity_error(identity) -> str | None:
        if identity is None:
            return None
        if not isinstance(identity, dict):
            return "p_identity must be a JSON object"
        allowed = {"action", "genus", "species", "common_name", "sporely_taxon_id", "provider", "fallback"}
        if set(identity) - allowed or not {"action", "genus", "species", "common_name"} <= set(identity):
            return "bad identity keys"
        action = identity.get("action")
        if action not in {"set_sporely", "set_external_unresolved", "clear"}:
            return "unknown action"
        if action == "set_sporely":
            tid = identity.get("sporely_taxon_id")
            if not isinstance(tid, int) or isinstance(tid, bool) or tid <= 0:
                return "set_sporely needs a positive integer sporely_taxon_id"
        elif "sporely_taxon_id" in identity:
            return "sporely_taxon_id only with set_sporely"
        provider = identity.get("provider")
        if action == "clear" and "provider" in identity:
            return "clear takes no provider"
        if action == "set_external_unresolved" and provider is None:
            return "set_external_unresolved needs a provider"
        if provider is not None:
            if set(provider) != {"source_system", "namespace", "external_id", "raw_external_id"}:
                return "bad provider keys"
            if not all(str(provider.get(k) or "").strip() for k in ("source_system", "namespace", "external_id")):
                return "blank provider member"
        if "fallback" in identity and not (
            identity["fallback"] == "external_unresolved" and action == "set_sporely" and provider is not None
        ):
            return "bad fallback"
        return None

    @staticmethod
    def _location_error(location) -> str | None:
        if location is None:
            return None
        if not isinstance(location, dict):
            return "p_location must be an object"
        op = location.get("op")
        if op == "set_point":
            keys = set(location) - {"op"}
            if not {"latitude", "longitude", "altitude", "accuracy", "source", "status"} <= keys \
                    or keys - {"latitude", "longitude", "altitude", "accuracy", "source", "status", "country_code"}:
                return "set_point keys"
            if (location["latitude"] is None) != (location["longitude"] is None):
                return "latitude and longitude together"
            if location["latitude"] is None and (location["altitude"] is not None or location["accuracy"] is not None):
                return "altitude/accuracy only beside a point"
            if (location["source"] is None) != (location["status"] is None):
                return "pair together"
            return None
        if op == "annotate_point":
            at = location.get("at")
            if not isinstance(at, dict) or at.get("latitude") is None or at.get("longitude") is None:
                return "annotate_point needs at"
            if "pair" not in location and "country_code" not in location:
                return "annotate_point needs pair or country_code"
            return None
        return "unknown location op"

    # ── the RPCs ─────────────────────────────────────────────────────────
    def save(self, user_id: str, params: dict):
        """Returns ``(http_status, body, headers)``."""
        self.calls.append({"rpc": "save_observation", "params": copy.deepcopy(params)})
        obs_id = params.get("p_observation_id")
        expected = params.get("p_expected_row_version")
        mutation_id = params.get("p_mutation_id")
        changes = params.get("p_changes", {})
        identity = params.get("p_identity")
        location = params.get("p_location")
        if obs_id is None or expected is None or mutation_id is None:
            return _error(400, "22023", "required", "invalid_input")
        error = self._changes_error(changes) or self._location_error(location)
        if error:
            return _error(400, "22023", f"Invalid save: {error}.", "invalid_input")
        error = self._identity_error(identity)
        if error:
            return _error(400, "22023", f"Invalid identity: {error}.", "invalid_identity")
        row = self._row(user_id, obs_id)
        if row is None:
            return _error(403, "42501", "not the owner", "not_owner")
        fingerprint = hashlib.sha256(json.dumps(
            ["save_observation", str(obs_id), int(expected), _canon(changes), _canon(identity), _canon(location)],
            sort_keys=True,
        ).encode()).hexdigest()
        receipt = self.receipts.get((user_id, str(mutation_id)))
        if receipt is not None:
            if receipt["original_status"] != "abandoned" and receipt["fingerprint"] != fingerprint:
                return _error(400, "22023", "mutation id reused", "mutation_id_reused")
            if receipt["observation_id"] != str(obs_id):
                return _error(400, "22023", "mutation id reused", "mutation_id_reused")
            return 200, {"status": "replay", "original": self._original(receipt), "row": copy.deepcopy(row)}, {}
        if self._budget_full(user_id):
            return self._rate_limited("save_budget")
        if int(row.get("row_version") or 1) != int(expected):
            return 200, {"status": "conflict", "row": copy.deepcopy(row)}, {}
        current_identity = {c: row.get(c) for c in _IDENTITY_COLUMNS}
        requested_identity = None
        if identity is not None:
            action = identity["action"]
            provider = identity.get("provider") or {}
            requested_identity = {
                "genus": identity["genus"], "species": identity["species"],
                "common_name": identity["common_name"],
                "selected_sporely_taxon_id": identity.get("sporely_taxon_id") if action == "set_sporely" else None,
                "taxon_identity_state": {"set_sporely": "sporely_v2",
                                         "set_external_unresolved": "external_unresolved"}.get(action),
                "taxon_identity_source_system": provider.get("source_system"),
                "taxon_identity_namespace": provider.get("namespace"),
                "taxon_identity_external_id": provider.get("external_id"),
                "taxon_identity_raw_external_id": provider.get("raw_external_id"),
            }
            if requested_identity != current_identity and not all(k in changes for k in _ASSESSMENT):
                return _error(400, "22023", "a taxon replacement must carry the assessment", "invalid_input")
        if location is not None and location.get("op") == "annotate_point":
            at = location["at"]
            if (row.get("gps_latitude"), row.get("gps_longitude")) != (at["latitude"], at["longitude"]):
                return 200, {"status": "conflict", "reason": "point_moved", "row": copy.deepcopy(row)}, {}
        patch = dict(changes)
        outcome = None
        if identity is not None:
            outcome = "applied"
            if identity["action"] == "set_sporely" and self.release_taxa is not None \
                    and int(identity["sporely_taxon_id"]) not in self.release_taxa:
                if row.get("selected_sporely_taxon_id") == identity["sporely_taxon_id"]:
                    outcome, requested_identity = "enrichment_refused", current_identity
                elif identity.get("provider") and identity.get("fallback") == "external_unresolved":
                    outcome = "preserved_unresolved"
                    requested_identity = {**requested_identity, "selected_sporely_taxon_id": None,
                                          "taxon_identity_state": "external_unresolved"}
                else:
                    self._record(user_id, mutation_id, obs_id, fingerprint, "refused", "not_in_release",
                                 "refused", self.release_id, row.get("row_version"), None)
                    return 200, {"status": "refused", "reason": "not_in_release",
                                 "identity_outcome": "refused", "release_id": self.release_id}, {}
            if requested_identity != current_identity:
                patch.update(requested_identity)
                genus = str(requested_identity["genus"] or "").strip()
                species = str(requested_identity["species"] or "").strip()
                patch["species_guess"] = f"{genus} {species}" if genus and species else None
        if location is not None:
            moved = None
            if location["op"] == "set_point":
                patch.update({
                    "gps_latitude": location["latitude"], "gps_longitude": location["longitude"],
                    "gps_altitude": location["altitude"], "gps_accuracy": location["accuracy"],
                    "location_source": location["source"], "location_status": location["status"],
                })
                moved = (row.get("gps_latitude"), row.get("gps_longitude")) != (
                    location["latitude"], location["longitude"])
                if moved:
                    patch["country_code"] = location.get("country_code")
                    patch["region_id"] = None
            else:
                if "pair" in location:
                    patch["location_source"] = location["pair"]["source"]
                    patch["location_status"] = location["pair"]["status"]
            if not moved and "country_code" in location:
                patch["country_code"] = location["country_code"]
                if row.get("country_code") != location["country_code"]:
                    patch["region_id"] = None
        changed = [k for k, v in patch.items() if not _same(row.get(k), v)]
        if not changed:
            self._record(user_id, mutation_id, obs_id, fingerprint, "no_change", None, outcome,
                         self.release_id if identity is not None else None, row.get("row_version"), None)
            return 200, {"status": "no_change", "row": copy.deepcopy(row), "identity_outcome": outcome,
                         "release_id": self.release_id if identity is not None else None}, {}
        before = copy.deepcopy(row)
        for key in changed:
            row[key] = patch[key]
        row["updated_at"] = self._now()
        bump_row_version(before, row)
        if self.after_update is not None:
            hook, self.after_update = self.after_update, None
            hook(row)
        image = {k: v for k, v in row.items() if k not in _IMAGE_EXCLUDED}
        self._record(user_id, mutation_id, obs_id, fingerprint, "updated", None, outcome,
                     self.release_id if identity is not None else None, row["row_version"], image)
        return 200, {"status": "updated", "row": copy.deepcopy(row), "identity_outcome": outcome,
                     "release_id": self.release_id if identity is not None else None}, {}

    def settle(self, user_id: str, params: dict):
        self.calls.append({"rpc": "settle_save_attempt", "params": copy.deepcopy(params)})
        obs_id = params.get("p_observation_id")
        mutation_id = params.get("p_mutation_id")
        if obs_id is None or mutation_id is None:
            return _error(400, "22023", "required", "invalid_input")
        row = self._row(user_id, obs_id)
        if row is None:
            return _error(403, "42501", "not the owner", "not_owner")
        receipt = self.receipts.get((user_id, str(mutation_id)))
        if receipt is not None:
            if receipt["observation_id"] != str(obs_id):
                return _error(400, "22023", "mutation id reused", "mutation_id_reused")
            return 200, {"status": "receipt", "original": self._original(receipt), "row": copy.deepcopy(row)}, {}
        if self._budget_full(user_id):
            return self._rate_limited("save_budget")
        self._record(user_id, mutation_id, obs_id, None, "abandoned", None, "none", None,
                     row.get("row_version"), None)
        return 200, {"status": "abandoned", "row": copy.deepcopy(row)}, {}

    def handle(self, user_id: str, rpc_name: str, params: dict):
        """``(status, body, headers)`` for one of the two RPCs, else ``None``."""
        if rpc_name == "save_observation":
            return self.save(user_id, dict(params or {}))
        if rpc_name == "settle_save_attempt":
            return self.settle(user_id, dict(params or {}))
        return None


class SaveRpcDouble:
    """Gives an object-level fake client the two save RPCs, over its own
    observation rows (``rows()``), with the D0 semantics above. Rows get a
    ``row_version`` when they have none."""

    def __init__(self, rows, now=None, *, user_id: str = "user"):
        from datetime import datetime, timezone

        self._rows_getter = rows
        self.user_id = user_id
        self.on_call = None  # callable(rpc_name, params), for fakes that log RPCs
        self.server = SaveObservationServer(self._rows, now or (lambda: datetime.now(timezone.utc).isoformat()))

    def _rows(self):
        rows = self._rows_getter()
        for row in rows:
            row.setdefault("row_version", 1)
            row.setdefault("user_id", self.user_id)
        return rows

    def _answer(self, answered):
        from utils.cloud_sync_impl import observation_save as wire
        from utils.cloud_sync_impl.errors import CloudWriteRejectedError

        status, body, headers = answered
        if isinstance(body, dict) and body.get("status"):
            return wire.SaveAnswer.parse(body, retry_after_header=headers.get("Retry-After"))
        raise CloudWriteRejectedError(
            f"RPC: {body}", status_code=status, code=body.get("code", ""),
            message=body.get("message", ""), hint=body.get("hint") or "",
        )

    def save_observation_rpc(self, request):
        self._rows()
        if self.on_call is not None:
            self.on_call("save_observation", request.params())
        return self._answer(self.server.save(self.user_id, request.params()))

    def settle_save_attempt_rpc(self, cloud_id, mutation_id):
        self._rows()
        return self._answer(self.server.settle(self.user_id, {
            "p_observation_id": cloud_id, "p_mutation_id": mutation_id,
        }))


def install_save_rpc(client, rows, *, user_id: str | None = None) -> SaveRpcDouble:
    """Attach ``SaveRpcDouble`` methods to an object-level fake client."""
    double = SaveRpcDouble(rows, user_id=user_id or getattr(client, "user_id", None) or "user")
    client.save_observation_rpc = double.save_observation_rpc
    client.settle_save_attempt_rpc = double.settle_save_attempt_rpc
    client.saves = double.server
    log = getattr(client, "rpcs", None)
    if isinstance(log, list):
        double.on_call = lambda name, params: log.append((name, dict(params)))
    return double


def accept_observation_saves(monkeypatch, calls: list | None = None):
    """For tests whose subject is not the observation write (media, children,
    summaries): every linked save succeeds as a no-op acknowledged with the
    classified remote row, as the old ``push_observation`` stubs did."""
    from utils import cloud_sync
    from utils.cloud_sync_impl.observation_save_push import SaveOutcome

    real = cloud_sync.save_linked_observation

    def fake_save(client, guard, local, remote, field_changes, **kwargs):
        if hasattr(client, "save_observation_rpc") and getattr(client, "saves", None) is not None:
            # A client with a save double: the real scheduler runs.
            return real(client, guard, local, remote, field_changes, **kwargs)
        if calls is not None:
            calls.append({"local": dict(local), "remote": dict(remote or {}), "field_changes": field_changes,
                          **kwargs})
        return SaveOutcome("nothing_to_send", acknowledged_row=dict(remote or {}))

    monkeypatch.setattr(cloud_sync, "save_linked_observation", fake_save)
    monkeypatch.setattr(cloud_sync, "save_created_identity", lambda *a, **k: None)


def make_versioned_fake(fake, rows, *, user_id: str | None = None,
                        writers=("_post", "_patch", "_patch_with_precondition", "_rpc",
                                 "edit_from_other_device", "edit_elsewhere")) -> SaveRpcDouble:
    """Give an in-memory fake client (rows held as dicts with ``id``) the D3
    server behaviour: the save RPCs, and ``row_version`` maintained by every
    write method it has, the way the version trigger keeps it."""
    double = install_save_rpc(fake, rows, user_id=user_id)

    def wrap(name):
        original = getattr(fake, name, None)
        if original is None or not callable(original):
            return

        def versioned(*args, **kwargs):
            before = {str(row.get("id")): copy.deepcopy(row) for row in rows()}
            result = original(*args, **kwargs)
            current = {str(row.get("id")): row for row in rows()}
            for row_id, row in current.items():
                bump_row_version(before.get(row_id), row)
            if isinstance(result, list):
                for item in result:
                    if isinstance(item, dict) and str(item.get("id")) in current:
                        live = current[str(item.get("id"))]
                        for column in ("row_version", *_INSERT_NULL_DEFAULTS):
                            if column in live:
                                item.setdefault(column, live[column])
                        item["row_version"] = live["row_version"]
            return result

        setattr(fake, name, versioned)

    for name in writers:
        wrap(name)
    return double
