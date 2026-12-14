"""Reference model of the per-unit edit-intent rules (spec revision 5.2).

Normative text: ``docs/plans/active/2026-12-14-sync-intent-spec.md``. This
module is a pure, deliberately small implementation of exactly those rules,
used as an oracle: B2 and C1 must reach the same decisions. It has no I/O and
no dependency on the production sync code.

A unit's value is one hashable object (``None``, a string, or a tuple for
bundles). Rows and clouds are dicts of unit -> value. One frozen
``Classification`` flows from ``classify`` through ``begin_send`` to
``acknowledge``; nothing after ``classify`` re-reads the row's intents to
decide what was sent.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field, replace

# ── Units ───────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class UnitSpec:
    kind: str = "scalar"            # scalar | date | visibility | point | identity | preserve
    depends_on: tuple[str, ...] = ()


UNITS: dict[str, UnitSpec] = {
    "notes": UnitSpec(),
    "habitat": UnitSpec(),
    "date": UnitSpec(kind="date"),
    "visibility": UnitSpec(kind="visibility"),
    # (genus, species, common_name, concept, state, source_system, namespace, external_id, raw)
    "identity": UnitSpec(kind="identity"),
    # (category, categories_json)
    "assessment": UnitSpec(depends_on=("identity",)),
    # (lat, lon, altitude, accuracy, source, status); altitude and accuracy are
    # cloud-only members the desktop never stores.
    "point": UnitSpec(kind="point"),
    # country_code; it describes a point.
    "geography": UnitSpec(depends_on=("point",)),
    # region_id: preserve-only. Never an intent, never sent, never reviewed;
    # the server clears it on a horizontal move or a country change.
    "region": UnitSpec(kind="preserve"),
}

GPS_TOLERANCE = 1e-6
VISIBILITY_RANK = {"private": 0, "friends": 1, "public": 2}

# What a replaced dependency carries for a dependent the user did not decide
# (spec §3.2): a new taxon clears the assessment, a moved point clears the
# country (D0 §4.4, §5.1).
REPLACEMENT_DEFAULT = {"assessment": (None, None), "geography": None}

# Before D3 (spec §3.3): an unresolved attempt is settled only once its
# request can no longer commit: the client's dispatch window, plus the
# server's statement timeout, plus a margin. Abstract time units here.
SETTLE_AFTER = 1.0


class _Sentinel:
    def __init__(self, name: str) -> None:
        self._name = name

    def __repr__(self) -> str:
        return self._name


UNKNOWN = _Sentinel("UNKNOWN")      # a base the desktop does not have (spec §6)
NOT_READ = _Sentinel("NOT_READ")    # a review whose cloud value no classification has recorded yet


class Stale(Exception):
    """A classification or review resolution that no longer matches the row."""


def wire(unit: str, value):
    if value is None or isinstance(value, _Sentinel):
        return value
    if UNITS[unit].kind == "date":
        return str(value)[:10]
    return value


def projection(unit: str, value):
    """The locally stored part of a unit (no cloud-only point members)."""
    if UNITS[unit].kind == "point" and value is not None and not isinstance(value, _Sentinel):
        return (value[0], value[1], None, None, value[4], value[5])
    return value


def _close(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(float(a), float(b), rel_tol=0.0, abs_tol=GPS_TOLERANCE)


def merge_eq(unit: str, a, b) -> bool:
    """The unit's wire comparator (not transitive for points)."""
    if isinstance(a, _Sentinel) or isinstance(b, _Sentinel):
        return False
    if UNITS[unit].kind == "point":
        if a is None or b is None:
            return a is None and b is None
        return (_close(a[0], b[0]) and _close(a[1], b[1])
                and a[2] == b[2] and a[3] == b[3] and a[4:] == b[4:])
    return wire(unit, a) == wire(unit, b)


def local_eq(unit: str, a, b) -> bool:
    """Equality of local projections: every comparison involving a local value
    or an intent (an intent value is local)."""
    return merge_eq(unit, projection(unit, a), projection(unit, b))


def context_value(dep: str, value):
    """The part of a dependency its dependents are decided for: the
    coordinates of a point (spec §4.2), otherwise the local projection."""
    if UNITS[dep].kind == "point" and value is not None and not isinstance(value, _Sentinel):
        return (value[0], value[1])
    return projection(dep, value)


def context_eq(dep: str, seen, value) -> bool:
    """Whether a dependency still has the value a dependent was decided for."""
    a, b = context_value(dep, seen), context_value(dep, value)
    if UNITS[dep].kind == "point" and a is not None and b is not None:
        return _close(a[0], b[0]) and _close(a[1], b[1])
    return merge_eq(dep, a, b)


def same_coordinates(a, b) -> bool:
    """Exact equality of latitude and longitude (D0 §5.1: the server's test)."""
    if a is None or b is None:
        return a is None and b is None
    return (a[0], a[1]) == (b[0], b[1])


def apply_lossless(unit: str, local, acknowledged):
    """The local value after taking ``acknowledged``; only what the wire carries."""
    if UNITS[unit].kind == "date" and local not in (None, UNKNOWN) and acknowledged is not None:
        text = str(local)
        if text[:10] == acknowledged:
            return local
        if len(text) > 10:
            return acknowledged + text[10:]
    return projection(unit, acknowledged)


def is_strictly_narrower(a, b) -> bool:
    return VISIBILITY_RANK.get(a, 99) < VISIBILITY_RANK.get(b, -1)


def _dependents(unit: str) -> list[str]:
    return [u for u, spec in UNITS.items() if unit in spec.depends_on]


# ── Rows ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Intent:
    unit: str
    value: object
    context: tuple                  # ((dependency, context_value the user saw), ...)
    intent_id: int


@dataclass(frozen=True)
class ReviewEntry:
    """What the review dialog shows beside the local value (spec §3.5)."""
    remote: object                  # the cloud value, or NOT_READ
    dependencies: tuple = ()        # ((dependency, value the save would leave), ...)


@dataclass(frozen=True)
class Attempt:
    attempt_id: int
    base_revision: int
    units: tuple                    # ((unit, intent id or None for a default, sent value), ...)
    recorded_at: float = 0.0


@dataclass
class Row:
    local: dict
    base: dict
    intents: dict = field(default_factory=dict)     # unit -> Intent
    attempt: Attempt | None = None                  # at most one (decision b)
    review: dict = field(default_factory=dict)      # unit -> ReviewEntry
    held: set = field(default_factory=set)          # units whose seen cloud value was not taken
    base_revision: int = 0
    next_id: int = 1

    def copy(self) -> "Row":
        return replace(self, local=dict(self.local), base=dict(self.base),
                       intents=dict(self.intents), review=dict(self.review), held=set(self.held))

    @property
    def pending(self) -> bool:
        return bool(self.intents or self.attempt or self.review or self.held)


# ── User writers (spec §2) ──────────────────────────────────────────────────


def user_edit(row: Row, unit: str, value, *, seen: dict | None = None,
              companions: dict | None = None) -> Row:
    """A user writer: the edit and its intent in one transaction.

    ``seen`` holds what the editor showed: the unit's own value and its
    dependency values (an editor may stay open across a pull). It defaults to
    the row's current local values. An edit made from a unit value the row no
    longer holds goes to review. ``companions`` are dependents the same writer
    decides with the edit (the country beside a move, the assessment beside a
    new taxon).
    """
    if UNITS[unit].kind == "preserve":
        raise ValueError(f"{unit} is preserve-only and has no user writer")
    new = row.copy()
    seen = dict(seen or {})
    current = new.local.get(unit)
    if UNITS[unit].kind == "date" and wire(unit, value) == wire(unit, current):
        new.local[unit] = value                  # a time-only change: nothing to sync
        return new
    new.local[unit] = value
    _add_intent(new, unit, value, tuple(
        (dep, context_value(dep, seen.get(dep, new.local.get(dep)))) for dep in UNITS[unit].depends_on
    ))
    if not local_eq(unit, seen.get(unit, current), current):
        new.review[unit] = ReviewEntry(NOT_READ)  # decided from a value the row no longer holds
    for dependent, companion in (companions or {}).items():
        if unit not in UNITS[dependent].depends_on:
            raise ValueError(f"{dependent} is not a dependent of {unit}")
        new.local[dependent] = companion
        _add_intent(new, dependent, companion, ((unit, context_value(unit, value)),))
    return new


def _add_intent(row: Row, unit: str, value, context: tuple) -> None:
    row.intents[unit] = Intent(unit, value, context, row.next_id)
    row.next_id += 1
    row.review.pop(unit, None)                   # a new decision by the user


def resolve(row: Row, unit: str, choice: str, *, shown_local, shown_remote) -> Row:
    """The user's choice for a unit under review (spec §3.5).

    ``shown_local`` and ``shown_remote`` are the values the dialog showed; the
    resolution is rejected if the row no longer holds them.
    """
    entry = row.review.get(unit)
    if (entry is None or entry.remote is NOT_READ or entry.remote != shown_remote
            or row.local.get(unit) != shown_local):
        raise Stale(f"the review of {unit} changed since the dialog read it")
    new = row.copy()
    del new.review[unit]
    if choice == "remote":
        new.intents.pop(unit, None)
        new.local[unit] = apply_lossless(unit, new.local.get(unit), entry.remote)
    elif choice == "local":
        _add_intent(new, unit, new.local.get(unit), tuple(
            (dep, context_value(dep, value)) for dep, value in entry.dependencies
        ))
    else:
        raise ValueError(choice)
    new.base[unit] = entry.remote                # the cloud value the user saw
    new.base_revision += 1
    return new


# ── Classification (spec §3.1, §3.2) ────────────────────────────────────────


@dataclass(frozen=True)
class Decision:
    kind: str                       # unchanged | apply_remote | send | shared_same | conflict
    intent_id: int | None = None
    reason: str = ""


@dataclass(frozen=True)
class Classification:
    """One frozen classification: what was read, decided and would be sent."""
    base_revision: int
    read: dict
    decisions: dict
    payload: dict                   # unit -> wire value (a point operation for point)
    sent_ids: dict                  # unit -> intent id, or None for a replacement default
    review: dict                    # unit -> ReviewEntry, for every conflict
    waiting: bool = False           # an attempt is outstanding: nothing is decided

    @property
    def under_review(self) -> bool:
        return bool(self.review)


def _installed(row: Row, remote: dict, decisions: dict, dep: str):
    """The dependency value the save leaves on the row: the sent value if the
    dependency is sent, otherwise the remote value."""
    if decisions[dep].kind == "send":
        return row.intents[dep].value
    return remote.get(dep)


def decide_units(row: Row, remote: dict) -> dict[str, Decision]:
    decisions: dict[str, Decision] = {}
    for unit, spec in UNITS.items():           # dependencies come before dependents
        base, r, local = row.base.get(unit), remote.get(unit), row.local.get(unit)
        intent = row.intents.get(unit)
        if spec.kind == "preserve":
            decisions[unit] = Decision("unchanged" if merge_eq(unit, r, base) else "apply_remote")
            continue
        if intent is None:
            if unit in row.review or base is UNKNOWN:
                decisions[unit] = (Decision("shared_same") if local_eq(unit, local, r)
                                   else Decision("conflict", reason="awaiting choice"))
            else:
                decisions[unit] = Decision("unchanged" if merge_eq(unit, r, base) else "apply_remote")
            continue
        iid = intent.intent_id
        if any(not context_eq(dep, seen, _installed(row, remote, decisions, dep))
               for dep, seen in intent.context):
            decisions[unit] = Decision("conflict", iid, "dependency differs from its context")
        elif local_eq(unit, intent.value, r):
            decisions[unit] = Decision("shared_same", iid)        # converged, whatever happened
        elif unit in row.review:
            decisions[unit] = Decision("conflict", iid, "awaiting choice")
        elif base is not UNKNOWN and merge_eq(unit, r, base):
            decisions[unit] = Decision("send", iid)
        else:
            decisions[unit] = Decision("conflict", iid, "both sides changed")
    return decisions


def point_operation(value, remote):
    """``annotate`` keeps the cloud's coordinates, altitude and accuracy; a
    move or a clear is ``set_point`` (D0 §5.1, §5.2)."""
    if value is not None and remote is not None and _close(value[0], remote[0]) and _close(value[1], remote[1]):
        return ("annotate", (remote[0], remote[1]), tuple(value[4:]))
    return ("set_point", value)


def _wire_payload(unit: str, value, remote: dict):
    if UNITS[unit].kind == "point":
        return point_operation(value, remote.get(unit))
    return wire(unit, value)


def _replaces(unit: str, sent) -> bool:
    return UNITS[unit].kind == "identity" or (UNITS[unit].kind == "point" and sent[0] == "set_point")


def classify(row: Row, remote: dict, decide=decide_units) -> Classification:
    if row.attempt is not None:
        return Classification(row.base_revision, dict(remote), {}, {}, {}, {}, waiting=True)
    decisions = decide(row, remote)
    review = {
        unit: ReviewEntry(remote.get(unit), tuple(
            (dep, _installed(row, remote, decisions, dep)) for dep in UNITS[unit].depends_on
        ))
        for unit, d in decisions.items() if d.kind == "conflict"
    }
    payload: dict = {}
    sent_ids: dict = {}
    if review:                                  # under review: a narrowing alone (spec §4.4)
        d, intent = decisions["visibility"], row.intents.get("visibility")
        if d.kind == "send" and is_strictly_narrower(intent.value, remote.get("visibility")):
            payload["visibility"], sent_ids["visibility"] = intent.value, intent.intent_id
    else:
        for unit, d in decisions.items():
            if d.kind == "send":
                payload[unit] = _wire_payload(unit, row.intents[unit].value, remote)
                sent_ids[unit] = d.intent_id
        for parent in list(payload):            # a replacement carries every dependent
            if not _replaces(parent, payload[parent]):
                continue
            for dependent in _dependents(parent):
                live = row.intents.get(dependent)
                if live is not None:
                    payload[dependent] = wire(dependent, live.value)
                    sent_ids[dependent] = live.intent_id
                else:
                    payload[dependent] = REPLACEMENT_DEFAULT[dependent]
                    sent_ids[dependent] = None
    return Classification(row.base_revision, dict(remote), decisions, payload, sent_ids, review)


# ── Attempts and acknowledgement (spec §3.3, §3.4) ──────────────────────────


def begin_send(row: Row, cls: Classification, now: float = 0.0) -> Row:
    """The pre-send record, committed before dispatch, with the
    classification's conflicts recorded in review in the same commit."""
    if cls.waiting or row.attempt is not None:
        raise AssertionError("one outstanding save per observation (decision b)")
    if row.base_revision != cls.base_revision:
        raise Stale("the base moved since the classification")
    if not cls.payload:
        raise ValueError("nothing to send")
    new = row.copy()
    new.review.update(cls.review)
    new.attempt = Attempt(
        new.next_id, cls.base_revision,
        tuple((u, cls.sent_ids[u], v) for u, v in cls.payload.items()), now,
    )
    new.next_id += 1
    return new


def acknowledge(row: Row, cls: Classification, answer: dict, evidence: set,
                attempt_id: int | None = None) -> Row:
    """One guarded acknowledgement of a classification and its attempt, if any.

    ``evidence``: the units the answer covers (before D3, only the sent units;
    in D3, the whole returned row). Ignored when stale: the base revision moved
    since classification, the attempt is not the current one, or (for a
    classification that sent nothing) an attempt is outstanding.
    """
    if cls.waiting or row.base_revision != cls.base_revision:
        return row
    if cls.payload:
        if row.attempt is None or row.attempt.attempt_id != attempt_id:
            return row
    elif row.attempt is not None:
        return row
    new = row.copy()
    new.review.update(cls.review)
    for unit in UNITS:
        if unit not in evidence:
            continue
        a = answer.get(unit)
        intent = new.intents.get(unit)
        d = cls.decisions[unit]
        if unit in cls.payload:
            sent_iid = cls.sent_ids[unit]
            is_sent = intent.intent_id == sent_iid if intent is not None else sent_iid is None
            if is_sent and intent is not None and any(
                not context_eq(dep, seen, answer.get(dep) if dep in evidence else cls.read.get(dep))
                for dep, seen in intent.context
            ):
                new.review[unit] = ReviewEntry(a, tuple(
                    (dep, answer.get(dep) if dep in evidence else cls.read.get(dep))
                    for dep in UNITS[unit].depends_on
                ))
                continue
            new.base[unit] = a
            if is_sent:
                new.intents.pop(unit, None)
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
            continue
        if cls.under_review:
            continue                              # under review only the narrowing is acknowledged
        if not merge_eq(unit, a, cls.read.get(unit)):
            continue                              # changed since the read: no evidence
        if d.kind == "shared_same":
            new.base[unit] = a
            new.review.pop(unit, None)
            if intent is None:
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
            elif intent.intent_id == d.intent_id and local_eq(unit, intent.value, a):
                del new.intents[unit]
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
        elif intent is None:                      # unchanged, apply_remote
            new.base[unit] = a
            new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
    for unit in evidence:
        if unit in new.intents or unit in new.review or merge_eq(unit, new.base.get(unit), answer.get(unit)):
            new.held.discard(unit)
        else:
            new.held.add(unit)                    # a cloud value seen and not taken
    if cls.payload:
        new.attempt = None
    new.base_revision += 1
    return new


def settle_attempt_read_only(row: Row, cloud: dict, now: float | None = None) -> Row:
    """Before D3, an unresolved attempt is settled by exact convergence only,
    and only once its request can no longer commit (spec §3.3).

    ``now=None`` means long after every deadline.
    """
    attempt = row.attempt
    if attempt is None or (now is not None and now < attempt.recorded_at + SETTLE_AFTER):
        return row
    new = row.copy()
    for unit, _iid, _value in attempt.units:
        intent = new.intents.get(unit)
        if intent is None:
            continue                              # no user edit at stake: classification decides
        if local_eq(unit, intent.value, cloud.get(unit)) and all(
            context_eq(dep, seen, cloud.get(dep)) for dep, seen in intent.context
        ):
            new.base[unit] = cloud.get(unit)
            del new.intents[unit]
            new.local[unit] = apply_lossless(unit, new.local.get(unit), cloud.get(unit))
        else:
            new.review[unit] = ReviewEntry(cloud.get(unit), tuple(
                (dep, cloud.get(dep)) for dep in UNITS[unit].depends_on
            ))
    new.attempt = None
    new.base_revision += 1
    return new


# ── Migration (spec §6) ─────────────────────────────────────────────────────


def migrate(local: dict, legacy_base: dict | None, *, linked: bool = True) -> Row | None:
    """B2's one-time conversion of a legacy row. ``None``: the create path sends it.

    A missing base becomes UNKNOWN for every unit; a usable base sends each
    unit whose local projection differs from it to review once.
    """
    if not linked:
        return None
    if legacy_base is None:
        return Row(local=dict(local), base={unit: UNKNOWN for unit in UNITS})
    review = {
        unit: ReviewEntry(NOT_READ)
        for unit, spec in UNITS.items()
        if spec.kind != "preserve" and legacy_base.get(unit) is not UNKNOWN
        and not local_eq(unit, local.get(unit), legacy_base.get(unit))
    }
    return Row(local=dict(local), base=dict(legacy_base), review=review)


# ── A simulated server and one sync round ───────────────────────────────────


def server_write(cloud: dict, changes: dict) -> tuple[dict, bool]:
    """The D0 effects of a save. Returns the new cloud and whether it was refused.

    ``set_point`` with a horizontal move (exact comparison) clears the region
    and sets the country to the supplied value or NULL; ``annotate`` is refused
    unless the point is still exactly at ``at``, and keeps the coordinates,
    altitude and accuracy. A country change clears the region. An identity
    replacement without the assessment is refused (D0 §4.4).
    """
    new = dict(cloud)
    if "identity" in changes and changes["identity"] != cloud.get("identity") and "assessment" not in changes:
        return cloud, True
    if "point" in changes:
        operation = changes["point"]
        current = cloud.get("point")
        if operation[0] == "annotate":
            if current is None or (current[0], current[1]) != operation[1]:
                return cloud, True                # point_moved: writes nothing
            new["point"] = tuple(current[:4]) + tuple(operation[2])
        else:
            value = operation[1]
            if not same_coordinates(current, value):
                new["region"] = None
                new["geography"] = changes.get("geography")
            new["point"] = value
    if "geography" in changes and changes["geography"] != cloud.get("geography"):
        new["region"] = None
    new.update({unit: value for unit, value in changes.items() if unit != "point"})
    return new, False


def sync_round(row: Row, cloud: dict, *, lose_answer: bool = False,
               crash_before_dispatch: bool = False, evidence: str = "full",
               now: float | None = None, classifier=classify) -> tuple[Row, dict]:
    """One sync of one row against a cloud with no interference during the round.

    Before D3 an attempt left by an earlier round is settled read-only first,
    if its deadline passed (spec §3.3); otherwise the row waits.
    ``evidence="sent"`` models a pre-D3 answer that covers only the sent units;
    ``"full"`` models D3's returned row.
    """
    row = settle_attempt_read_only(row, cloud, now)
    cls = classifier(row, cloud)
    if cls.waiting:
        return row, cloud
    attempt_id = None
    if cls.payload:
        row = begin_send(row, cls, 0.0 if now is None else now)
        if crash_before_dispatch:
            return row, cloud
        cloud, refused = server_write(cloud, cls.payload)
        if refused or lose_answer:
            return row, cloud
        attempt_id = row.attempt.attempt_id
    units = set(UNITS) if evidence == "full" or not cls.payload else set(cls.payload)
    return acknowledge(row, cls, cloud, units, attempt_id), cloud


def snapshot(row: Row) -> tuple:
    return (dict(row.local), dict(row.base), dict(row.intents), row.attempt,
            dict(row.review), set(row.held), row.base_revision)
