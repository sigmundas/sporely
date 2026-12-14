"""Reference model of the per-unit edit-intent rules (spec revision 5.1).

Normative text: ``docs/plans/active/2026-12-14-sync-intent-spec.md``. This
module is a pure, deliberately small implementation of exactly those rules,
used as an oracle: B2 and C1 must reach the same decisions. It has no I/O and
no dependency on the production sync code.

A unit's value is one hashable object (``None``, a string, or a tuple for
bundles). Rows and clouds are dicts of unit -> value.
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
    # region_id: preserve-only. Never an intent, never sent; the server clears
    # it on a horizontal move.
    "region": UnitSpec(kind="preserve"),
}

GPS_TOLERANCE = 1e-6
VISIBILITY_RANK = {"private": 0, "friends": 1, "public": 2}


class _Unknown:
    def __repr__(self) -> str:
        return "UNKNOWN"


UNKNOWN = _Unknown()                # a base the desktop does not have (spec §6)


def wire(unit: str, value):
    if value is None or value is UNKNOWN:
        return value
    if UNITS[unit].kind == "date":
        return str(value)[:10]
    return value


def projection(unit: str, value):
    """The locally stored part of a unit (no cloud-only point members)."""
    if UNITS[unit].kind == "point" and value not in (None, UNKNOWN):
        return (value[0], value[1], None, None, value[4], value[5])
    return value


def _close(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(float(a), float(b), rel_tol=0.0, abs_tol=GPS_TOLERANCE)


def merge_eq(unit: str, a, b) -> bool:
    """The unit's classification equality (not transitive for points)."""
    if a is UNKNOWN or b is UNKNOWN:
        return False
    if UNITS[unit].kind == "point":
        if a is None or b is None:
            return a is None and b is None
        return (_close(a[0], b[0]) and _close(a[1], b[1])
                and a[2] == b[2] and a[3] == b[3] and a[4:] == b[4:])
    return wire(unit, a) == wire(unit, b)


def context_eq(unit: str, seen, remote) -> bool:
    """Whether a dependency still has the value the user saw (local projection)."""
    return merge_eq(unit, projection(unit, seen), projection(unit, remote))


def horizontal(a, b) -> bool:
    if a is None or b is None:
        return (a is None) != (b is None)
    return not (_close(a[0], b[0]) and _close(a[1], b[1]))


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


# ── Rows ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Intent:
    unit: str
    value: object
    context: tuple                  # ((dependency, value the user saw), ...)
    intent_id: int


@dataclass(frozen=True)
class Attempt:
    attempt_id: int
    base_revision: int
    units: tuple                    # ((unit, intent_id, sent value), ...)

    def sent(self) -> dict:
        return {unit: value for unit, _iid, value in self.units}

    def intent_id(self, unit: str):
        return next((iid for u, iid, _v in self.units if u == unit), None)


@dataclass
class Row:
    local: dict
    base: dict
    intents: dict = field(default_factory=dict)     # unit -> Intent
    attempt: Attempt | None = None                  # at most one (decision b)
    review: set = field(default_factory=set)        # units awaiting the user's choice
    base_revision: int = 0
    next_id: int = 1

    def copy(self) -> "Row":
        return replace(self, local=dict(self.local), base=dict(self.base),
                       intents=dict(self.intents), review=set(self.review))

    @property
    def pending(self) -> bool:
        return bool(self.intents or self.attempt or self.review)


def _dependents(unit: str) -> list[str]:
    return [u for u, spec in UNITS.items() if unit in spec.depends_on]


def user_edit(row: Row, unit: str, value, *, seen: dict | None = None,
              companions: dict | None = None) -> Row:
    """A user writer (spec §2): the edit and its intent in one transaction.

    ``seen`` holds the dependency values the user actually saw while editing
    (an editor may stay open across a pull); it defaults to the current local
    values. ``companions`` are dependent units the same writer decides with
    the edit (the country beside a move, the assessment beside a new taxon).
    A live dependent intent decided for another value of ``unit``, with no
    companion, goes to review: it is never sent beside the new value.
    """
    if UNITS[unit].kind == "preserve":
        raise ValueError(f"{unit} is preserve-only and has no user writer")
    new = row.copy()
    if UNITS[unit].kind == "date" and wire(unit, value) == wire(unit, new.local.get(unit)):
        new.local[unit] = value                  # a time-only change: nothing to sync
        return new
    new.local[unit] = value
    seen = dict(seen or {})
    context = tuple(
        (dep, projection(dep, seen.get(dep, new.local.get(dep)))) for dep in UNITS[unit].depends_on
    )
    new.intents[unit] = Intent(unit, value, context, new.next_id)
    new.next_id += 1
    new.review.discard(unit)                     # a new decision by the user
    for dependent in _dependents(unit):
        if companions and dependent in companions:
            new.local[dependent] = companions[dependent]
            new.intents[dependent] = Intent(
                dependent, companions[dependent], ((unit, projection(unit, value)),), new.next_id,
            )
            new.next_id += 1
            new.review.discard(dependent)
            continue
        live = new.intents.get(dependent)
        if live is not None and not all(
            context_eq(dep, seen_value, value) for dep, seen_value in live.context if dep == unit
        ):
            new.review.add(dependent)            # decided for another value of `unit`
    return new


def resolve(row: Row, unit: str, choice: str, remote: dict) -> Row:
    """The user's choice for a unit under review."""
    new = row.copy()
    new.review.discard(unit)
    if choice == "remote":
        new.intents.pop(unit, None)
        new.base[unit] = remote.get(unit)
        new.local[unit] = apply_lossless(unit, new.local.get(unit), remote.get(unit))
    elif choice == "local":
        intent = new.intents.get(unit)
        value = new.local.get(unit)
        context = tuple((dep, projection(dep, remote.get(dep))) for dep in UNITS[unit].depends_on)
        new.intents[unit] = Intent(unit, value, context, new.next_id)
        new.next_id += 1
        new.base[unit] = remote.get(unit)        # the cloud value the user chose to replace
        del intent
    else:
        raise ValueError(choice)
    new.base_revision += 1
    return new


# ── Classification (spec §3.1) ──────────────────────────────────────────────


@dataclass(frozen=True)
class Decision:
    kind: str                       # unchanged | apply_remote | send | shared_same | conflict
    intent_id: int | None = None
    reason: str = ""


def classify(row: Row, remote: dict) -> dict[str, Decision]:
    decisions: dict[str, Decision] = {}
    attempt_units = row.attempt.sent() if row.attempt else {}
    for unit, spec in UNITS.items():           # dependencies come before dependents
        base, r, local = row.base.get(unit), remote.get(unit), row.local.get(unit)
        intent = row.intents.get(unit)
        if spec.kind == "preserve" or intent is None:
            if unit in row.review:
                decisions[unit] = (Decision("shared_same") if merge_eq(unit, local, r)
                                   else Decision("conflict", reason="awaiting choice"))
            elif base is UNKNOWN:
                decisions[unit] = (Decision("unchanged") if merge_eq(unit, local, r)
                                   else Decision("conflict", reason="no usable base"))
            else:
                decisions[unit] = Decision("unchanged" if merge_eq(unit, r, base) else "apply_remote")
            continue
        iid = intent.intent_id
        if merge_eq(unit, r, intent.value):
            decisions[unit] = Decision("shared_same", iid)        # converged, whatever happened
        elif unit in row.review:
            decisions[unit] = Decision("conflict", iid, "awaiting choice")
        elif unit in attempt_units:
            decisions[unit] = Decision("conflict", iid, "ambiguous outcome")   # spec §3.3
        elif any(
            not context_eq(dep, seen, remote.get(dep))
            and not _travels_together(row, decisions, dep, seen)
            for dep, seen in intent.context
        ):
            decisions[unit] = Decision("conflict", iid, "dependency moved")
        elif base is not UNKNOWN and merge_eq(unit, r, base):
            decisions[unit] = Decision("send", iid)
        else:
            decisions[unit] = Decision("conflict", iid, "both sides changed")
    return decisions


def _travels_together(row: Row, decisions: dict, dep: str, seen) -> bool:
    dep_intent = row.intents.get(dep)
    return (dep_intent is not None
            and decisions.get(dep, Decision("unchanged")).kind == "send"
            and context_eq(dep, seen, dep_intent.value))


def under_review(decisions: dict[str, Decision]) -> bool:
    return any(d.kind == "conflict" for d in decisions.values())


def payload(row: Row, remote: dict, decisions: dict[str, Decision]) -> dict:
    """What a save carries (spec §3.2, §4.4)."""
    if under_review(decisions):
        d, intent = decisions.get("visibility"), row.intents.get("visibility")
        if (d is not None and d.kind == "send" and intent is not None
                and merge_eq("visibility", remote.get("visibility"), row.base.get("visibility"))
                and is_strictly_narrower(intent.value, remote.get("visibility"))):
            return {"visibility": intent.value}
        return {}
    sends = {u for u, d in decisions.items() if d.kind == "send"}
    for unit in list(sends):                    # companions survive into the payload
        for dependent in _dependents(unit):
            if dependent in row.intents and decisions[dependent].kind in ("send", "shared_same"):
                sends.add(dependent)
    return {u: wire(u, row.intents[u].value) for u in sends}


# ── Attempts and acknowledgement (spec §3.3, §3.4) ──────────────────────────


def begin_send(row: Row, decisions: dict[str, Decision], sent: dict) -> Row:
    """The pre-send record, committed before dispatch."""
    if row.attempt is not None:
        raise AssertionError("one outstanding save per observation (decision b)")
    new = row.copy()
    new.attempt = Attempt(
        new.next_id, row.base_revision,
        tuple((u, row.intents[u].intent_id, v) for u, v in sent.items()),
    )
    new.next_id += 1
    return new


def acknowledge(row: Row, attempt_id: int | None, decisions: dict[str, Decision],
                remote_read: dict, acknowledged: dict, evidence: set) -> Row:
    """One guarded acknowledgement of a classification (and its attempt, if any).

    ``evidence``: the units the answer actually covers (before D3, only the
    sent units; in D3, the whole returned row). A stale acknowledgement (an
    unknown attempt, or a base revision that moved since classification) is
    ignored.
    """
    attempt = row.attempt
    if attempt_id is not None and (attempt is None or attempt.attempt_id != attempt_id):
        return row
    revision = attempt.base_revision if attempt_id is not None else None
    new = row.copy()
    if revision is not None and new.base_revision != revision:
        return row
    sent = attempt.sent() if attempt_id is not None else {}
    holding = under_review(decisions)
    for unit, d in decisions.items():
        if unit not in evidence:
            continue
        a = acknowledged.get(unit)
        intent = new.intents.get(unit)
        if d.kind == "conflict":
            new.review.add(unit)
            continue
        if unit in sent:
            sent_iid = attempt.intent_id(unit)
            moved = intent is not None and intent.intent_id == sent_iid and any(
                not context_eq(dep, seen, acknowledged.get(dep)) for dep, seen in intent.context
            )
            if moved:
                new.review.add(unit)
                continue
            new.base[unit] = a
            if intent is not None and intent.intent_id == sent_iid:
                del new.intents[unit]
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
            continue
        if not merge_eq(unit, a, remote_read.get(unit)):
            continue                              # changed since the read: no evidence
        if d.kind == "send":
            continue                              # held back by a review
        if d.kind == "apply_remote":
            if holding or intent is not None:
                continue                          # held, or a newer user edit wins nothing
            new.base[unit] = a
            new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
        elif d.kind == "shared_same":
            new.base[unit] = a
            new.review.discard(unit)
            if intent is not None and intent.intent_id == d.intent_id:
                del new.intents[unit]
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
            elif intent is None:
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
        else:                                     # unchanged
            new.base[unit] = a
            if intent is None:
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
    if attempt_id is not None:
        new.attempt = None
    new.base_revision += 1
    return new


# ── A simulated server and one sync round ───────────────────────────────────


def server_write(cloud: dict, changes: dict) -> dict:
    """The D0 effects of a save: a horizontal move clears geography it does not set."""
    new = dict(cloud)
    if "point" in changes and horizontal(cloud.get("point"), changes["point"]):
        new["region"] = None
        if "geography" not in changes:
            new["geography"] = None
    new.update(changes)
    return new


def sync_round(row: Row, cloud: dict, *, lose_answer: bool = False,
               crash_before_dispatch: bool = False, evidence: str = "full") -> tuple[Row, dict]:
    """One sync of one row against a cloud with no interference during the round.

    Before D3 an attempt left by an earlier round is settled read-only first
    (spec §3.3). ``evidence="sent"`` models a pre-D3 answer that covers only
    the sent units; ``"full"`` models D3's returned row.
    """
    row = settle_attempt_read_only(row, cloud)
    read = dict(cloud)
    decisions = classify(row, read)
    sent = payload(row, read, decisions)
    attempt_id = None
    if sent:
        row = begin_send(row, decisions, sent)
        attempt_id = row.attempt.attempt_id
        if crash_before_dispatch:
            return row, cloud
        cloud = server_write(cloud, sent)
        if lose_answer:
            return row, cloud
    units = set(UNITS) if evidence == "full" or not sent else set(sent)
    return acknowledge(row, attempt_id, decisions, read, cloud, units), cloud


def settle_attempt_read_only(row: Row, cloud: dict) -> Row:
    """Before D3, an unresolved attempt is settled only by exact convergence.

    Each attempt unit whose cloud value equals the live intent converges; the
    others stay under review (the outcome is unknown, spec §3.3).
    """
    if row.attempt is None:
        return row
    new = row.copy()
    for unit, _iid, _value in row.attempt.units:
        intent = new.intents.get(unit)
        if intent is not None and merge_eq(unit, cloud.get(unit), intent.value):
            new.base[unit] = cloud.get(unit)
            del new.intents[unit]
        elif intent is not None:
            new.review.add(unit)
    new.attempt = None
    new.base_revision += 1
    return new


def snapshot(row: Row) -> tuple:
    return (dict(row.local), dict(row.base), dict(row.intents), row.attempt, set(row.review))
