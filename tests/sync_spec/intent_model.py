"""Reference model of the per-unit edit-intent rules (spec revision 5.2).

Normative text: ``docs/plans/active/2026-12-14-sync-intent-spec.md``. This
module is a pure, deliberately small implementation of exactly those rules,
used as an oracle: B2 and C1 must reach the same decisions. It has no I/O and
no dependency on the production sync code.

A unit's value is one hashable object (``None``, a string, or a tuple for
bundles). Rows and clouds are dicts of unit -> value; a cloud may also carry
a row version under ``VERSION``. One frozen ``Classification`` flows from
``classify`` through ``begin_send`` to ``acknowledge``. Every commit derived
from a read is guarded by the row's local revision when that read started.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field, replace

# ── Units ───────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class UnitSpec:
    kind: str = "scalar"            # scalar | date | visibility | point | identity | preserve
    depends_on: tuple[str, ...] = ()
    arity: int | None = None        # the tuple length of a usable value


UNITS: dict[str, UnitSpec] = {
    "notes": UnitSpec(),
    "habitat": UnitSpec(),
    "date": UnitSpec(kind="date"),
    "visibility": UnitSpec(kind="visibility"),
    # (genus, species, common_name, concept, state, source_system, namespace, external_id, raw)
    "identity": UnitSpec(kind="identity"),
    # (category, categories_json)
    "assessment": UnitSpec(depends_on=("identity",), arity=2),
    # (lat, lon, altitude, accuracy, source, status); altitude and accuracy are
    # cloud-only members the desktop never stores.
    "point": UnitSpec(kind="point", arity=6),
    # country_code; it describes a point's coordinates.
    "geography": UnitSpec(depends_on=("point",)),
    # region_id: preserve-only. Never an intent, never sent, never reviewed;
    # the server clears it on a horizontal move or a country change.
    "region": UnitSpec(kind="preserve"),
}

GPS_TOLERANCE = 1e-6
VISIBILITY_RANK = {"private": 0, "friends": 1, "public": 2}
VERSION = "__version__"             # the cloud row version (D0 §2)

# What a replaced dependency carries for a dependent the user did not decide
# (spec §3.2): a new taxon clears the assessment, a moved point the country.
REPLACEMENT_DEFAULT = {"assessment": (None, None), "geography": None}

# Before D3 (spec §3.3, §9): an unresolved attempt is settled only by a read
# that started once its request could no longer commit: the client's
# dispatch window, plus the server's statement timeout, plus a margin.
SETTLE_AFTER = 1.0


class _Sentinel:
    def __init__(self, name: str) -> None:
        self._name = name

    def __repr__(self) -> str:
        return self._name


UNKNOWN = _Sentinel("UNKNOWN")      # a base the desktop does not have (spec §6)
NOT_READ = _Sentinel("NOT_READ")    # a review whose cloud value no classification has recorded yet


class Stale(Exception):
    """A commit whose inputs no longer match the row."""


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
    """Equality of local projections."""
    return merge_eq(unit, projection(unit, a), projection(unit, b))


def same_coordinates(a, b) -> bool:
    """Exact equality of latitude and longitude (D0 §5.1: the server's test)."""
    if a is None or b is None:
        return a is None and b is None
    return (a[0], a[1]) == (b[0], b[1])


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


def _covers(read: dict) -> None:
    missing = set(UNITS) - set(read)
    if missing:
        raise ValueError(f"a read covers every unit; absent is not NULL: {sorted(missing)}")


# ── Rows ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Intent:
    unit: str
    value: object
    context: tuple                  # ((dependency, context_value the user chose or saw), ...)
    intent_id: int
    moves: bool = False             # point only: the user changed the coordinates (§4.2)


def intent_eq(intent: Intent, remote) -> bool:
    """Whether the cloud holds the intent's value. A move is compared exactly
    on the coordinates; everything else on local projections."""
    if UNITS[intent.unit].kind == "point" and intent.moves:
        if intent.value is None or remote is None:
            return intent.value is None and remote is None
        return same_coordinates(intent.value, remote) and tuple(intent.value[4:]) == tuple(remote[4:])
    return local_eq(intent.unit, intent.value, remote)


@dataclass(frozen=True)
class ReviewEntry:
    """What the review dialog shows beside the local value (spec §3.5)."""
    remote: object                  # the cloud value, or NOT_READ
    dependencies: tuple = ()        # ((dependency, value the save would leave), ...)


@dataclass
class Row:
    local: dict
    base: dict
    intents: dict = field(default_factory=dict)     # unit -> Intent
    attempt: "Attempt | None" = None                # at most one (decision b)
    review: dict = field(default_factory=dict)      # unit -> ReviewEntry
    held: set = field(default_factory=set)          # units a full read must still reconcile
    revision: int = 0                               # bumped by every local commit
    next_id: int = 1

    def copy(self) -> "Row":
        return replace(self, local=dict(self.local), base=dict(self.base),
                       intents=dict(self.intents), review=dict(self.review), held=set(self.held))

    @property
    def pending(self) -> bool:
        return bool(self.intents or self.attempt or self.review or self.held)


def _commit(row: Row) -> Row:
    new = row.copy()
    new.revision += 1
    return new


# ── User writers (spec §2) ──────────────────────────────────────────────────


def user_edit(row: Row, unit: str, value, *, seen: dict | None = None,
              companions: dict | None = None) -> Row:
    """A user writer: the edit and its intent in one transaction.

    ``seen`` holds what the editor showed: the unit, its dependencies and its
    companions' prior values (an editor may stay open across a pull). It
    defaults to the row's current local values. ``companions`` are dependents
    decided with the edit (the country beside a move, the assessment beside a
    new taxon).
    """
    if UNITS[unit].kind == "preserve":
        raise ValueError(f"{unit} is preserve-only and has no user writer")
    new = _commit(row)
    seen = dict(seen or {})
    shown, current = seen.get(unit, new.local.get(unit)), new.local.get(unit)
    composed, edited = _compose(unit, value, shown, current)
    if not edited:
        new.local[unit] = composed               # a time-only change: nothing to sync
        return new
    moved = UNITS[unit].kind == "point" and not same_coordinates(value, shown)
    previous = new.intents.get(unit)
    _write(new, unit, composed, shown, tuple(
        (dep, context_value(dep, seen.get(dep, new.local.get(dep)))) for dep in UNITS[unit].depends_on
    ), moves=moved or (previous is not None and previous.moves))
    chosen = shown if UNITS[unit].kind == "point" and not moved else value
    for dependent, companion in (companions or {}).items():
        if unit not in UNITS[dependent].depends_on:
            raise ValueError(f"{dependent} is not a dependent of {unit}")
        _write(new, dependent, companion, seen.get(dependent, new.local.get(dependent)),
               ((unit, context_value(unit, chosen)),))
    return new


def _compose(unit: str, value, shown, current):
    """The new local value: the parts the user changed relative to ``shown``
    from ``value``, the others from ``current`` (date: day and time; point:
    coordinates and pair). Returns it and whether the wire unit was edited."""
    kind = UNITS[unit].kind
    if None in (value, shown, current) or kind not in ("date", "point"):
        return value, True
    if kind == "date":
        day = value[:10] if value[:10] != shown[:10] else current[:10]
        time = value[10:] if value[10:] != shown[10:] else current[10:]
        return day + time, value[:10] != shown[:10]
    coordinates = value[:2] if not same_coordinates(value, shown) else current[:2]
    pair = value[4:] if value[4:] != shown[4:] else current[4:]
    return tuple(coordinates) + (None, None) + tuple(pair), True


def _write(row: Row, unit: str, value, shown, context: tuple, moves: bool = False) -> None:
    stale = not local_eq(unit, shown, row.local.get(unit))
    row.local[unit] = value
    row.intents[unit] = Intent(unit, value, context, row.next_id, moves)
    row.next_id += 1
    if stale or unit in row.review:
        # Decided from a value the row no longer holds, or edited under review:
        # the unit stays under review, and any open dialog must read again.
        row.review[unit] = ReviewEntry(NOT_READ)


def resolve(row: Row, unit: str, choice: str, *, shown_local, shown: ReviewEntry) -> Row:
    """The user's choice for a unit under review (spec §3.5).

    ``shown_local`` and ``shown`` are what the dialog showed; the resolution
    is rejected if the row no longer holds them, or while an attempt is
    outstanding. The chosen value becomes a fresh intent bound to the shown
    dependencies.
    """
    entry = row.review.get(unit)
    if (row.attempt is not None or entry is None or entry.remote is NOT_READ
            or entry != shown or row.local.get(unit) != shown_local):
        raise Stale(f"the review of {unit} changed since the dialog read it")
    if choice not in ("local", "remote"):
        raise ValueError(choice)
    new = _commit(row)
    del new.review[unit]
    if choice == "remote":
        new.local[unit] = apply_lossless(unit, new.local.get(unit), entry.remote)
    new.intents[unit] = Intent(unit, new.local[unit], tuple(
        (dep, context_value(dep, value)) for dep, value in entry.dependencies
    ), new.next_id, UNITS[unit].kind == "point" and not same_coordinates(new.local[unit], entry.remote))
    new.next_id += 1
    new.base[unit] = entry.remote                # the cloud value the user saw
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
    revision: int                   # the row's revision when the read started
    read: dict
    decisions: dict
    payload: dict                   # unit -> wire value (an operation for point and geography)
    sent_ids: dict                  # unit -> intent id, or None for a replacement default
    review: dict                    # unit -> ReviewEntry, for every conflict
    waiting: bool = False           # an attempt is outstanding: nothing is decided

    @property
    def under_review(self) -> bool:
        return bool(self.review)


def point_operation(intent: Intent, remote):
    """``set_point`` when the user moved or cleared the point to coordinates
    the cloud does not hold exactly; otherwise ``annotate`` at the cloud's
    exact coordinates, which keeps its altitude, accuracy and geography
    (D0 §5.1, §5.2)."""
    if intent.value is None or remote is None or (intent.moves and not same_coordinates(intent.value, remote)):
        return ("set_point", intent.value)
    return ("annotate", (remote[0], remote[1]), tuple(intent.value[4:]))


def _installed(row: Row, remote: dict, decisions: dict, dep: str):
    """The dependency value the save leaves on the row: what its planned
    operation installs if it is sent, otherwise the remote value."""
    if decisions[dep].kind != "send":
        return remote.get(dep)
    intent = row.intents[dep]
    if UNITS[dep].kind == "point":
        operation = point_operation(intent, remote.get(dep))
        if operation[0] == "annotate":
            return tuple(remote[dep][:4]) + tuple(operation[2])
    return intent.value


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
        elif intent_eq(intent, r):
            decisions[unit] = Decision("shared_same", iid)        # converged, whatever happened
        elif unit in row.review:
            decisions[unit] = Decision("conflict", iid, "awaiting choice")
        elif base is not UNKNOWN and merge_eq(unit, r, base):
            decisions[unit] = Decision("send", iid)
        else:
            decisions[unit] = Decision("conflict", iid, "both sides changed")
    return decisions


def _replaces(unit: str, sent) -> bool:
    return UNITS[unit].kind == "identity" or (UNITS[unit].kind == "point" and sent[0] == "set_point")


def classify(row: Row, remote: dict, decide=decide_units, read_revision: int | None = None) -> Classification:
    """``read_revision``: the row's revision when the read started (default: now)."""
    _covers(remote)
    revision = row.revision if read_revision is None else read_revision
    if row.attempt is not None:
        return Classification(revision, dict(remote), {}, {}, {}, {}, waiting=True)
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
                intent = row.intents[unit]
                payload[unit] = (point_operation(intent, remote.get(unit)) if UNITS[unit].kind == "point"
                                 else wire(unit, intent.value))
                sent_ids[unit] = d.intent_id
        for parent in list(payload):            # a replacement carries every dependent
            if not _replaces(parent, payload[parent]):
                continue
            for dependent in _dependents(parent):
                live = row.intents.get(dependent)
                payload[dependent] = wire(dependent, live.value) if live else REPLACEMENT_DEFAULT[dependent]
                sent_ids[dependent] = live.intent_id if live else None
        if "geography" in payload and "point" not in payload and remote.get("point") is not None:
            point = remote["point"]             # a country alone is bound to its point (D0 §5.2)
            payload["geography"] = ("at", (point[0], point[1]), payload["geography"])
    return Classification(revision, dict(remote), decisions, payload, sent_ids, review)


# ── Attempts and acknowledgement (spec §3.3, §3.4) ──────────────────────────


@dataclass(frozen=True)
class Attempt:
    attempt_id: int
    revision: int                   # the row's revision right after the pre-send record
    classification: Classification  # the only classification its answer can acknowledge
    recorded_at: float = 0.0


def begin_send(row: Row, cls: Classification, now: float = 0.0) -> Row:
    """The pre-send record, committed before dispatch, with the
    classification's conflicts recorded in review in the same commit."""
    if cls.waiting or row.attempt is not None:
        raise AssertionError("one outstanding save per observation (decision b)")
    if row.revision != cls.revision:
        raise Stale("the row changed since the read: classify again")
    if not cls.payload:
        raise ValueError("nothing to send")
    new = _commit(row)
    new.review.update(cls.review)
    new.attempt = Attempt(new.next_id, new.revision, cls, now)
    new.next_id += 1
    return new


def acknowledge(row: Row, cls: Classification, answer: dict, evidence: set,
                attempt_id: int | None = None) -> Row:
    """One guarded acknowledgement of a classification and its attempt, if any.

    ``answer`` is the server's row after the save, or, for a classification
    that sent nothing, its own read. ``evidence``: the units the answer covers
    (before D3, only the sent units; in D3, the whole returned row). Ignored
    when the row changed since the read (or since the pre-send record), when
    the attempt or its classification is not the current one, when the answer
    does not cover every sent unit, or, for a classification that sent
    nothing, while an attempt is outstanding.
    """
    if cls.waiting:
        return row
    if cls.payload:
        attempt = row.attempt
        if (attempt is None or attempt.attempt_id != attempt_id or attempt.classification is not cls
                or row.revision != attempt.revision or not set(cls.payload) <= evidence):
            return row
    elif row.attempt is not None or row.revision != cls.revision:
        return row
    new = _commit(row)
    new.review.update(cls.review)
    for unit in UNITS:
        if unit not in evidence:
            continue
        a, intent, d = answer.get(unit), new.intents.get(unit), cls.decisions[unit]
        if unit in cls.payload:
            _take(new, unit, a)
        elif d.kind == "shared_same":
            if intent is not None and (not intent_eq(intent, a) or any(
                dep in new.intents for dep, _seen in intent.context
            )):
                continue                          # not proven by the answer, or a companion waiting for its parent
            _take(new, unit, a)
        elif d.kind in ("unchanged", "apply_remote") and not cls.under_review:
            _take(new, unit, a)
    new.held |= set(UNITS) - evidence             # not covered: a full read must reconcile them
    for unit in evidence:
        a = answer.get(unit)
        if unit in new.intents or unit in new.review or (
            merge_eq(unit, new.base.get(unit), a) and local_eq(unit, new.local.get(unit), a)
        ):
            new.held.discard(unit)
        else:
            new.held.add(unit)                    # a cloud value seen and not taken
    new.attempt = None
    return new


def _take(row: Row, unit: str, value) -> None:
    """The unit takes the cloud value: base, local, and its intent and review retire."""
    row.base[unit] = value
    row.local[unit] = apply_lossless(unit, row.local.get(unit), value)
    row.intents.pop(unit, None)
    row.review.pop(unit, None)


def settle_attempt_read_only(row: Row, cloud: dict, read_started_at: float | None = None,
                             read_revision: int | None = None) -> Row:
    """Before D3, an unresolved attempt is settled by exact convergence only,
    by a read that started after its request could no longer commit and
    after the row's last local change (spec §3.3). ``None`` means: a read
    that starts now, long after every deadline.
    """
    attempt = row.attempt
    if attempt is None:
        return row
    if read_started_at is not None and read_started_at < attempt.recorded_at + SETTLE_AFTER:
        return row
    if read_revision is not None and read_revision != row.revision:
        return row
    _covers(cloud)
    new = _commit(row)
    for unit in attempt.classification.payload:
        intent = new.intents.get(unit)
        if intent is None:
            continue
        if intent_eq(intent, cloud.get(unit)) and all(
            context_eq(dep, seen, cloud.get(dep)) for dep, seen in intent.context
        ):
            _take(new, unit, cloud.get(unit))
        else:
            new.review[unit] = ReviewEntry(cloud.get(unit), tuple(
                (dep, cloud.get(dep)) for dep in UNITS[unit].depends_on
            ))
    new.held |= set(UNITS)                        # the next full read reconciles the rest
    new.attempt = None
    return new


# ── Migration (spec §6) ─────────────────────────────────────────────────────


def _usable(unit: str, value):
    arity = UNITS[unit].arity
    if value is None or value is UNKNOWN or arity is None:
        return value
    return value if isinstance(value, tuple) and len(value) == arity else UNKNOWN


def migrate(local: dict, legacy_base: dict | None, *, linked: bool = True) -> Row | None:
    """B2's one-time conversion of a legacy row. ``None``: the create path sends it.

    Every unit whose base is absent or unusable is UNKNOWN; every unit whose
    local projection differs from a usable base becomes a candidate intent
    under review (preserve-only units are only held). Every such unit is held
    until a full read.
    """
    if not linked:
        return None
    base = {unit: _usable(unit, (legacy_base or {}).get(unit, UNKNOWN)) for unit in UNITS}
    row = Row(local=dict(local), base=base)
    for unit, spec in UNITS.items():
        if base[unit] is not UNKNOWN and local_eq(unit, local.get(unit), base[unit]):
            continue
        row.held.add(unit)
        if spec.kind == "preserve" or base[unit] is UNKNOWN:
            continue
        row.intents[unit] = Intent(unit, local.get(unit), tuple(
            (dep, context_value(dep, local.get(dep))) for dep in spec.depends_on
        ), row.next_id, spec.kind == "point" and not same_coordinates(local.get(unit), base[unit]))
        row.next_id += 1
        row.review[unit] = ReviewEntry(NOT_READ)
    return row


# ── A simulated server and one sync round ───────────────────────────────────


def web_write(cloud: dict, **changes) -> dict:
    """Another client's write: it advances the row version."""
    return {**cloud, **changes, VERSION: (cloud.get(VERSION) or 0) + 1}


def server_write(cloud: dict, changes: dict, *, expected: dict) -> tuple[dict, bool]:
    """The D0 effects of a save. Returns the new cloud and whether it was refused.

    ``expected`` is the classification's read: the save is refused if the row
    (its version) changed since (D0 §3.1 step 8; spec §3.2). ``set_point``
    with a horizontal move (exact) clears the region and sets the country to
    the supplied value or NULL; ``annotate``, and a country bound ``at`` a
    point, are refused unless the point is still exactly there. A country
    change clears the region. An identity replacement without the assessment,
    and any preserve-only unit, are refused (D0 §4.4).
    """
    if cloud != expected or any(UNITS[unit].kind == "preserve" for unit in changes):
        return cloud, True
    changes = dict(changes)
    current = cloud.get("point")
    country = changes.get("geography")
    if isinstance(country, tuple) and country[0] == "at":
        if current is None or (current[0], current[1]) != country[1]:
            return cloud, True                    # point_moved: writes nothing
        changes["geography"] = country[2]
    if "identity" in changes and changes["identity"] != cloud.get("identity") and "assessment" not in changes:
        return cloud, True
    new = dict(cloud)
    if "point" in changes:
        operation = changes.pop("point")
        if operation[0] == "annotate":
            if current is None or (current[0], current[1]) != operation[1]:
                return cloud, True                # point_moved: writes nothing
            new["point"] = tuple(current[:4]) + tuple(operation[2])
        else:
            if not same_coordinates(current, operation[1]):
                new["region"] = None
                new["geography"] = changes.get("geography")
            new["point"] = operation[1]
    if "geography" in changes and changes["geography"] != cloud.get("geography"):
        new["region"] = None
    new.update(changes)
    new[VERSION] = (cloud.get(VERSION) or 0) + 1
    return new, False


def sync_round(row: Row, cloud: dict, *, lose_answer: bool = False,
               crash_before_dispatch: bool = False, evidence: str = "full",
               now: float | None = None, classifier=classify) -> tuple[Row, dict]:
    """One sync of one row against a cloud with no interference during the round.

    The round's read starts at ``now``. Settlement of an earlier attempt and
    the classification use that one read as one step (spec §3.3); a row
    whose attempt cannot settle yet waits. ``evidence="sent"`` models a
    pre-D3 answer that covers only the sent units; ``"full"`` models D3's
    returned row.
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
        cloud, refused = server_write(cloud, cls.payload, expected=cls.read)
        if refused or lose_answer:
            return row, cloud
        attempt_id = row.attempt.attempt_id
    units = set(UNITS) if evidence == "full" or not cls.payload else set(cls.payload)
    return acknowledge(row, cls, cloud, units, attempt_id), cloud


def snapshot(row: Row) -> tuple:
    return (dict(row.local), dict(row.base), dict(row.intents), row.attempt,
            dict(row.review), set(row.held), row.revision)
