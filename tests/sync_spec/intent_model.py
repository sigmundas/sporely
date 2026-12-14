"""Reference model of the per-unit edit-intent rules.

Normative text: ``docs/plans/active/2026-12-14-sync-intent-spec.md``. This
module is a pure, deliberately small implementation of exactly those rules,
used as an oracle: B2 and C1 must reach the same decisions. It has no I/O and
no dependency on the production sync code.

Values are plain Python values. A unit's value is one hashable object:
``None``, a string, or a tuple for bundles. Rows and clouds are dicts of
unit -> value.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field, replace

# ── Units ───────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class UnitSpec:
    kind: str = "scalar"              # scalar | date | visibility | point | identity
    depends_on: tuple[str, ...] = ()


UNITS: dict[str, UnitSpec] = {
    "notes": UnitSpec(),
    "habitat": UnitSpec(),
    "date": UnitSpec(kind="date"),
    "visibility": UnitSpec(kind="visibility"),
    # identity value: (genus, species, concept, state, source_system, namespace, external_id, raw)
    "identity": UnitSpec(kind="identity"),
    # assessment value: (category, categories_json)
    "assessment": UnitSpec(depends_on=("identity",)),
    # point value: (lat, lon, altitude, accuracy, source, status); altitude and
    # accuracy are cloud-only members the desktop never stores.
    "point": UnitSpec(kind="point"),
    # geography value: (country_code, region_id)
    "geography": UnitSpec(depends_on=("point",)),
}

GPS_TOLERANCE = 1e-6
VISIBILITY_RANK = {"private": 0, "friends": 1, "public": 2}


def wire(unit: str, value):
    """What the cloud can represent of a value."""
    if value is None:
        return None
    kind = UNITS[unit].kind
    if kind == "date":
        return str(value)[:10]
    return value


def _close(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(float(a), float(b), rel_tol=0.0, abs_tol=GPS_TOLERANCE)


def merge_eq(unit: str, a, b) -> bool:
    """The unit's classification equality (not transitive for points)."""
    kind = UNITS[unit].kind
    if kind == "point":
        if a is None or b is None:
            return a is None and b is None
        return (
            _close(a[0], b[0]) and _close(a[1], b[1])
            and a[2] == b[2] and a[3] == b[3] and a[4:] == b[4:]
        )
    return wire(unit, a) == wire(unit, b)


def local_projection(unit: str, value):
    """The locally stored part of a unit (no cloud-only point members)."""
    if UNITS[unit].kind == "point" and value is not None:
        return (value[0], value[1], None, None, value[4], value[5])
    return value


def apply_lossless(unit: str, local, acknowledged):
    """Local value after taking ``acknowledged``, changing only what the wire carries."""
    kind = UNITS[unit].kind
    if kind == "date":
        if local is not None and acknowledged is not None and str(local)[:10] == acknowledged:
            return local                       # same day: keep the local time
        if local is not None and acknowledged is not None and len(str(local)) > 10:
            return acknowledged + str(local)[10:]   # new day, local time of day kept
        return acknowledged
    return local_projection(unit, acknowledged)


def is_strictly_narrower(a, b) -> bool:
    return VISIBILITY_RANK.get(a, 99) < VISIBILITY_RANK.get(b, -1)


# ── Rows ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Intent:
    unit: str
    value: object
    context: tuple            # ((dependency, value as the user saw it), ...)
    intent_id: int


@dataclass
class Row:
    local: dict
    base: dict
    intents: dict = field(default_factory=dict)      # unit -> Intent
    presend: dict = field(default_factory=dict)      # unit -> (intent_id, sent value)
    review: set = field(default_factory=set)         # units under review
    next_intent_id: int = 1

    def copy(self) -> "Row":
        return replace(
            self, local=dict(self.local), base=dict(self.base), intents=dict(self.intents),
            presend=dict(self.presend), review=set(self.review),
        )

    @property
    def pending(self) -> bool:
        return bool(self.intents or self.presend or self.review)


def user_edit(row: Row, unit: str, value) -> Row:
    """A user writer: the edit and its intent in one step; context from local deps."""
    new = row.copy()
    new.local[unit] = value
    context = tuple((dep, new.local.get(dep)) for dep in UNITS[unit].depends_on)
    new.intents[unit] = Intent(unit, value, context, new.next_intent_id)
    new.next_intent_id += 1
    return new


# ── Classification (spec §3.1) ──────────────────────────────────────────────


@dataclass(frozen=True)
class Decision:
    kind: str                 # unchanged | apply_remote | send | shared_same | conflict
    intent_id: int | None = None
    reason: str = ""


def classify(row: Row, remote: dict) -> dict[str, Decision]:
    decisions: dict[str, Decision] = {}
    for unit in UNITS:
        base, remote_value = row.base.get(unit), remote.get(unit)
        intent = row.intents.get(unit)
        if intent is None:
            decisions[unit] = Decision(
                "unchanged" if merge_eq(unit, remote_value, base) else "apply_remote",
            )
            continue
        effective_base = base
        sent = row.presend.get(unit)
        if sent is not None and merge_eq(unit, remote_value, sent[1]):
            effective_base = sent[1]
        moved = [
            dep for dep, seen in intent.context
            if not merge_eq(dep, remote.get(dep), seen)
            and not _travels_together(row, decisions, dep, seen)
        ]
        if moved:
            decisions[unit] = Decision("conflict", intent.intent_id, f"dependency moved: {moved}")
        elif merge_eq(unit, remote_value, intent.value):
            decisions[unit] = Decision("shared_same", intent.intent_id)
        elif merge_eq(unit, remote_value, effective_base):
            decisions[unit] = Decision("send", intent.intent_id)
        else:
            decisions[unit] = Decision("conflict", intent.intent_id, "both sides changed")
    return decisions


def _travels_together(row: Row, decisions: dict[str, Decision], dep: str, seen) -> bool:
    """The dependency is sent in the same save with the value the context saw.

    ``UNITS`` lists every dependency before its dependents, so its decision
    is already made."""
    dep_intent = row.intents.get(dep)
    return (
        dep_intent is not None
        and decisions.get(dep, Decision("unchanged")).kind in ("send", "shared_same")
        and merge_eq(dep, dep_intent.value, seen)
    )


def under_review(row: Row, decisions: dict[str, Decision]) -> bool:
    return bool(row.review) or any(d.kind == "conflict" for d in decisions.values())


def payload(row: Row, remote: dict, decisions: dict[str, Decision]) -> dict:
    """What a save carries (spec §3.2, §4.4)."""
    sends = {u: row.intents[u].value for u, d in decisions.items() if d.kind == "send"}
    if not under_review(row, decisions):
        return {u: wire(u, v) for u, v in sends.items()}
    visibility = sends.get("visibility")
    if visibility is not None and is_strictly_narrower(visibility, remote.get("visibility")):
        return {"visibility": visibility}
    return {}


def begin_send(row: Row, decisions: dict[str, Decision], sent: dict) -> Row:
    """The pre-send record, committed before dispatch (spec §3.3)."""
    new = row.copy()
    for unit, value in sent.items():
        new.presend[unit] = (decisions[unit].intent_id, value)
    return new


# ── Acknowledgement (spec §3.4) ─────────────────────────────────────────────


def acknowledge(row: Row, decisions: dict[str, Decision], sent: dict, acknowledged: dict,
                *, review: bool) -> Row:
    """Apply an acknowledged image to the row as it is now (``row`` is live)."""
    new = row.copy()
    for unit, decision in decisions.items():
        a = acknowledged.get(unit)
        intent = new.intents.get(unit)
        intent_is_classified = intent is not None and intent.intent_id == decision.intent_id
        if decision.kind == "conflict":
            new.review.add(unit)
            continue
        if decision.kind == "send" and unit not in sent:
            continue                     # held back (review): nothing acknowledged
        if decision.kind in ("send", "shared_same") and intent_is_classified:
            moved = [dep for dep, seen in intent.context
                     if not merge_eq(dep, acknowledged.get(dep), seen)]
            if moved:
                new.review.add(unit)
                continue
        if decision.kind == "apply_remote":
            if review:
                continue                 # held until the review is resolved
            if intent is not None:
                continue                 # a newer user edit: base stays, a real conflict
            new.base[unit] = a
            new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
            continue
        new.base[unit] = a
        if decision.kind in ("send", "shared_same"):
            if intent_is_classified:
                del new.intents[unit]
                new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
        elif intent is None:             # unchanged, no intent now
            new.local[unit] = apply_lossless(unit, new.local.get(unit), a)
        new.presend.pop(unit, None)
    return new


# ── A simulated cloud and one sync round ────────────────────────────────────


def server_write(cloud: dict, changes: dict) -> dict:
    new = dict(cloud)
    new.update(changes)
    return new


def sync_round(row: Row, cloud: dict, *, lose_answer: bool = False) -> tuple[Row, dict]:
    """Classify, send, and acknowledge against a cloud with no interference.

    ``lose_answer`` models a write that lands but whose answer never arrives
    (or a crash after the server applied it): the pre-send record stays and
    nothing is acknowledged.
    """
    decisions = classify(row, cloud)
    review = under_review(row, decisions)
    sent = payload(row, cloud, decisions)
    row = begin_send(row, decisions, sent)
    cloud = server_write(cloud, sent) if sent else cloud
    if lose_answer and sent:
        return row, cloud
    return acknowledge(row, decisions, sent, cloud, review=review), cloud
