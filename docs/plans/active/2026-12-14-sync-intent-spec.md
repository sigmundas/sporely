# Per-unit edit intents: the executable specification (D0 revision 5.1)

This is revision 5 of `2026-12-14-d0-save-observation-contract.md`, for the
local side that B2 and C1 build on. The owner decided (2026-12-14) to build it
as tests plus a specification rather than another paper round.

The rules are **executable**:
- `tests/sync_spec/intent_model.py` is a pure reference model of them;
- `tests/sync_spec/test_intent_model.py` checks the model against every open
  finding of the fourth challenge and the B2 check, and enumerates all small
  scenarios to check the invariants exhaustively;
- `tests/test_cloud_sync_intent_e2e.py` drives the real sync through the B4
  harness, with strict xfails where today's code breaks a rule.

B2 and C1 must agree with the model. Their tests are parametrised over the
model and the implementation.

## 1. Why intents

Four review rounds kept needing the same evidence: **which unit the user
changed, and what that change depended on.** Some examples:
- a Red List edit for taxon A must not land after the web changed the taxon to
  B;
- a country decided for point B must not stay beside a later point C;
- a narrowing must come from the user's visibility edit, not from a difference
  with the cloud;
- a same-field revert must survive a crash.

A per-row edit counter cannot carry this. A per-unit intent can.

## 2. Definitions

- **Unit:** as in D0 §1.1, with dependencies:
  - each scalar column;
  - `date`, which is lossless (§5);
  - `visibility`, which has the narrowing rule (§4.4);
  - AI selection;
  - assessment, which depends on identity;
  - `spore_statistics`;
  - identity: the name and the complete tuple, `common_name` included;
  - point;
  - geography (`country_code`), which depends on point;
  - `region_id`, which is **preserve-only**: no intent and no writer, and the
    server clears it on a horizontal move;
  - child units: each image row and each measurement row.
- **Intent.** A **user writer** creates it in the same SQLite transaction as
  the edit. It holds:
  - the unit;
  - the complete new value;
  - a **context**: the dependency values **the user saw**, recorded as their
    local projections. An editor may stay open across a pull, so the writer
    passes what it displayed;
  - an intent id.

  There is at most one live intent per unit, and a newer edit to the unit
  supersedes it.
  - **An edit to a dependency** (identity, point) decides its dependents in
    the same writer. It either carries **companions** (the assessment chosen
    for the new taxon, the country chosen for the new point), or it sends
    every live dependent intent decided for another value to review.
  - **A date edit that changes only the time of day** creates no intent: the
    wire carries only the day.
  - **Sync-owned writes** (the pull's apply, materialization, link repair,
    baseline writes) never create or change intents. They consume intents only
    through §3.4.
- **Attempt:** the pre-send record of one save (§3.3). There is at most one
  per observation (decision b).
- **Review:** the units awaiting the user's choice.
- **Pending:** a row with a live intent, an attempt, a review, or a pending
  child. "Blocked" is a separate state.

## 3. Rules

`B` is the base, `L` the local value, `R` the remote value, and `=` is the
unit's merge comparator. A dependency context is compared on local
projections, so a point's cloud-only altitude and accuracy never look like a
move.

### 3.1 Classification of a unit

Dependencies are classified before their dependents.

1. **No intent.**
   - The unit is under review: `shared_same` if `L = R`, else `conflict`.
   - `B` is unknown (§6): `unchanged` if `L = R`, else `conflict`.
   - Otherwise: `unchanged` if `R = B`, else `apply_remote`.
2. **Intent `I`:**
   1. `R = I.value`: `shared_same`. It converged, whatever happened.
   2. The unit is under review: `conflict`.
   3. The unit is in an unresolved attempt: `conflict`. The outcome is
      unknown (§3.3).
   4. A dependency `d` with `R[d] ≠ I.context[d]` makes it `conflict`.
      **Exception:** `d` is decided `send` in the same classification, with an
      intent value equal to `I.context[d]`.
   5. `B` known and `R = B`: `send`.
   6. Otherwise: `conflict`.
3. **Review.** A classification with any `conflict` puts the row under
   review. Under review:
   - nothing is sent except §4.4;
   - `apply_remote` is held (rule 7.1.6);
   - `send` units wait.

### 3.2 What a save carries

- The `send` units.
- **Companions:** every dependent intent whose dependency is sent travels with
  it, even when the dependent alone would be `shared_same`. Example: the
  country `NO` chosen for a move must reach the server, even though the old
  country was also `NO`, because D0 clears an omitted country on a horizontal
  move.
- Never `region_id`, and never an unchanged column.

### 3.3 Attempts, and outcomes that are unknown

- **Before dispatch,** in its own commit, the attempt records the intent id
  and sent value of each unit, and the base revision.
- **A crash, a lost answer or a refusal** leaves it unresolved.
- **Before D3, an unresolved attempt is settled read-only,** at the start of
  the next sync:
  - a unit whose cloud value equals its live intent converges;
  - **every other unit goes to review.**

  A matching cloud value never proves who wrote it. Treating "cloud equals
  what we sent" as agreed would republish an audience the web user
  deliberately reverted, or take as agreed a value the web chose itself after
  the desktop crashed before sending. Revision 5's inference to that effect is
  withdrawn.
- **In D3,** the server receipt makes the outcome exact (D0 §6), and the
  attempt is acknowledged by its replay.

### 3.4 Acknowledgement

There is one guarded acknowledgement per classification.

- **It is ignored** if the attempt it names is not the current one, or if the
  base revision moved since the attempt was recorded.
- **`evidence`** is the set of units the answer covers: before D3, only the
  sent units; in D3, the whole returned row. **Units outside `evidence` are
  never touched.**

For each unit in `evidence`:

| Decision | Base | Local and intent |
|---|---|---|
| a sent unit (`send`, or a companion) | the acknowledged value, unless a dependency of its live, sent intent differs from its context (then review) | if the live intent is the sent one: consume it, and set local to `apply(L, A)`. A newer intent stays, and local is untouched. |
| not sent, and `A ≠` the classified read | unchanged | unchanged: there is no evidence the classified value still stands |
| `apply_remote` | `A`, unless under review or an intent now exists | `apply(L, A)` under the same condition |
| `shared_same` | `A`, and leaves review | consume the classified intent and `apply(L, A)`. With a newer intent, local is untouched. |
| `unchanged` | `A` | `apply(L, A)` if no intent exists |
| `conflict` | unchanged | the unit goes to review |

The base revision increases with every acknowledgement.

### 3.5 Resolving a review

The user's choice for a unit under review:

- **Remote:** drop the intent; base and local take the cloud value.
- **Local:** a fresh intent, whose context is the cloud's current
  dependencies; the base takes the cloud value, so the next sync sends the
  local value.

A unit also leaves review by itself when both sides converge (§3.1, rule 1).

## 4. Unit policies

### 4.1 Assessment and identity

- An assessment intent's context is the identity the user saw.
- An identity edit either carries a companion assessment, which may be an
  explicit clear, or sends a live assessment intent for the old taxon to
  review. While that review is open, the new identity waits too: there are no
  writes beside manual work.

### 4.2 Point and geography

- A geography intent's context is the point it was decided for. The dialog
  already remembers which coordinates produced a country lookup
  (`ui/observation_details_dialog.py:4155`).
- A move carries its country as a companion.
- The context is compared on local projections, so editing the country of a
  phone-recorded point (one with altitude and accuracy) is not a dependency
  move.

### 4.3 Identity evidence

- Intents and bases hold the wire identity: the name, `common_name`, and the
  complete tuple with `raw` exactly as received.
- The local proof projection is separate and is never an intent value.
- First import and update share one projection, which never promotes
  suggestion text into a name.
- The model represents the identity as one opaque value. C1 implements the
  projections and tests them.

### 4.4 Visibility narrowing during review

Under review, a `visibility` intent is sent **alone** only when all of these
hold:
- its decision is `send`, so its attempt is not unresolved;
- `R = B` **literally**, not against an effective base;
- its value is strictly narrower than `R`.

Its acknowledgement settles only visibility: identity, notes and every other
unit keep their intents and their review state.

Outside review, visibility is an ordinary unit. A local narrower value without
an intent is evidence of nothing.

## 5. Lossless apply

`apply(L, A)` changes only what the wire carries:

- **`date`:** the day only. The local time of day is kept. If the days are
  equal, local is unchanged.
- **Point:** coordinates and the pair only. Local holds no altitude or
  accuracy.
- **Identity:** the wire identity. The proof projection is recomputed locally.

## 6. Migration (B2)

Migration never invents an edit and never discards one:

- **A linked row whose base is missing or unusable** gets the base `UNKNOWN`.
  At the first classification, every unit where local and remote differ goes
  to review. Nothing is sent and nothing is applied until the user decides.
- **A linked row with a usable base, whose local value differs from the base
  in the local projection** (a legacy dirty row, or a row stamped synced over
  an in-flight edit, the B4 scenario): that unit goes to review once. A
  difference that disappears under projection, such as media-only dirtiness
  or the point's cloud-only members, is not a difference.
- **Clean rows:** no intents, no review.
- **Unlinked rows:** the create path sends them.
- **The `settings` key/value snapshots** move to the baseline table in one
  transaction, with their child sections and accepted decisions.

The owner is the only desktop user, so a one-time review of legacy
differences is accepted (owner decision, 2026-12-14: no compatibility code).

## 7. What the model does not cover

These stay in D0 and are checked by their own tests:
- the server's answers, receipts and replay (D0 §3, §6);
- deletion (D0 §9);
- the D1 items of D0 §14.2.

C1 tests these local parts separately:
- the identity projections (§4.3);
- child units;
- AI selection;
- `spore_statistics`.

## 8. Review history

- **Revision 5:** the Codex challenge held the oracle. Every trace it gave is
  now a named test in `test_intent_model.py`:
  - a pre-send match that cannot establish authorship;
  - a partial answer that nulled the omitted units;
  - context taken from the current row instead of what the user saw;
  - companions dropped from the payload;
  - reviews that never cleared;
  - a missing attempt guard;
  - the narrowing scope;
  - migration;
  - the point context;
  - a vacuous enumeration.
- **Revision 5.1:** the enumeration checks the exact decision and outcome of
  every scalar state, and both resolutions of every review. A mutation test
  proves it rejects a model that sends every intent to review.
- **Revision 5.1 challenge:** the oracle is still held. B2.0 design work may
  proceed. B2 and C1 must not use 5.1 as a conformance oracle yet. Codex
  reproduced each finding below with the model's own functions, and
  revision 5.2 answers them.

  **Data loss, privacy, or incorrect cloud writes:**
  1. **A pull acknowledgement has no guard.** One that names no attempt skips
     the base-revision check. A delayed one can lower the base under a live
     intent and republish a private observation. Every acknowledgement must
     carry its classification's base revision.
  2. **`begin_send` reads the current intents.** It takes intent ids and the
     base revision from the current row, so an edit made between `payload`
     and `begin_send` is recorded against the older payload and then
     consumed. One frozen classification (intent ids, base revision, payload)
     must flow from `classify` through `begin_send` to `acknowledge`.
  3. **A pre-D3 write can land after recovery.** An unanswered PATCH can still
     commit after the read-only settlement. Read-only settlement may run only
     after the dispatched request can no longer commit: the dispatch time
     plus the server's statement timeout, plus a margin. That limit is a
     stated pre-D3 guarantee; D3's receipts remove it.
  4. **"Travels together" checks the wrong taxon.** It must compare the
     dependent's context with the dependency value **the save will leave on
     the row**: the sent value if the dependency is sent, otherwise the
     remote value.
     - An identity replacement always carries an assessment: the user's
       companion, or an explicit clear by default (as the web clears on a
       free-text reidentification).
     - A live assessment intent decided for the old taxon goes to review.
  5. **A review can consume a companion before its parent moves.**
     - A companion is consumed only together with its sent parent.
     - Under review, only a sent narrowing is acknowledged, and nothing else
       is.
     - The conflicts of a classification are recorded in review in the same
       commit as the attempt, before dispatch, so a lost narrowing answer
       cannot lose them.
  6. **The point unit erases phone measurements.** A provenance-only point
     edit must be an `annotate_point` (same coordinates, exact comparison),
     which keeps the cloud's altitude and accuracy. The simulated server must
     clear the region on a country change, and compare horizontal moves
     exactly.
  7. **A stale editor or dialog can authorise an unseen change.**
     - An intent also records the unit value the user saw. A remote value
       different from that is a conflict, even without dependencies (an
       editor open across a pull).
     - A review resolution carries the local and remote values the dialog
       showed. It is rejected if the row no longer matches them.

  **Missing transitions and evidence:**
  - Migration needs an executable `migrate()` in the oracle, with tests.
  - A preserve-only unit never enters review.
  - An unknown base compares local projections.
  - Held `apply_remote` work keeps the row pending.
  - The acknowledgement's dependency check falls back to the classified read,
    not to `None`, when the answer omits the dependency.
  - `shared_same` consumes an intent only if the answer also merge-equals the
    intent value (the comparator is not transitive).

  **Child units and identity:** these stay C1 obligations with their own
  tests (§7), including retaining the local proven concept after
  `preserved_unresolved`.

  **The tests themselves:**
  - `_row_for` must honour `local` without an intent.
  - Synthetic attempts need their own intent ids.
  - The mutation test must drive the outcome checks too.
  - New cases are needed: out-of-order classifications; review plus
    narrowing plus a lost answer; dependency edits on both sides of the
    pre-send record.
  - The B2 revert e2e test must also check the cloud value and a durable
    review.
