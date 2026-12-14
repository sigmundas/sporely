# Per-unit edit intents: the executable specification (D0 revision 5)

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
  - identity;
  - point;
  - geography, which depends on point;
  - child units: each image row and each measurement row.
- **Intent:** a record created by a **user writer**, in the same SQLite
  transaction as the edit. It holds the unit, the complete new unit value, a
  **context** (the values of the units it depends on, as the user saw them),
  and a monotonic intent id.
  - There is at most one live intent per unit. A newer user edit to the unit
    replaces it (supersedes it).
  - **Sync-owned writes never create, change or consume intents directly.**
    These are the pull's apply, media materialization, link repair and baseline
    writes. They consume intents only through §3.4's acknowledgement.
- **Pending:** a row is pending when it has any of these:
  - a live intent;
  - a pending child;
  - a pre-send record (§3.3);
  - a reconcile flag;
  - a review.

  "Blocked" (privacy or quota) is a separate state. Push, pull pruning and the
  UI selectors use these same definitions.

## 3. Rules

`B` is the base, `L` the local value, `R` the remote value. Equality is the
unit's merge comparator unless marked *exact*.

### 3.1 Classification of a unit

1. **No intent.**
   - `R = B`: `unchanged`.
   - `R ≠ B`: `apply_remote`.

   A local difference without an intent is never a local change: it is
   overwritten by `apply_remote`, or kept by `unchanged`. Migration (§6)
   creates intents for existing local changes, so this loses nothing.
2. **Intent `I`.**
   1. If a pre-send record holds `S` for the unit and `R = S`, the effective
      base is `S`: the write landed, and it is agreed.
   2. **Dependency check.** For each dependency `d` in `I.context`, if
      `R[d] ≠ I.context[d]`, the unit is `conflict`: the thing it describes
      moved under it.
      - **Exception:** `d` itself is decided `send` or `shared_same` in the
        same classification, with an intent value equal to
        `I.context[d]`. Then the two travel together.
      - Dependencies are classified before their dependents.
   3. `R = I.value`: `shared_same` (converged).
   4. `R = effective base`: `send`.
   5. Otherwise: `conflict`.
3. **A row under review** sends nothing, except §4.4. The rest of the
   classification still runs, and `apply_remote` units are held until the
   review is resolved (rule 7.1.6 of the plan).

### 3.2 What a save carries

Only `send` units, each as its complete unit value. Unchanged columns are never
sent. When a `send` unit has a dependency that is also `send`, both travel in
the same save.

### 3.3 The pre-send record

Before dispatch, in its own commit, the record holds the intent id and the sent
value for each `send` unit.
- It is cleared only in the acknowledging transaction (§3.4).
- A crash, a lost answer, a partial sequence or a refusal leaves it in place.
- It feeds §3.1 rule 2.1.

### 3.4 Acknowledgement

`A` is the acknowledged image: the returned row in D3, or, before D3, the
values of a request that answered success. This happens in one guarded
transaction per row, conditional on the link. For each unit:

| Decision at classification | Base becomes | Local and intent |
|---|---|---|
| `send` (intent `i` sent) | `A[u]` | If the live intent is still `i`: consume it, and set local to `apply(L, A[u])` (§5). If a newer intent exists, it stays; local is untouched. |
| `shared_same` | `A[u]` | consume the intent if it is still the classified one; local to `apply(L, A[u])` |
| `unchanged` | `A[u]` | if no intent exists now: local to `apply(L, A[u])`. Otherwise local is untouched, and the intent is classified next time. |
| `apply_remote` | `A[u]` if applied; otherwise unchanged | applied only if no intent was created for the unit since classification. Otherwise not applied, and the base stays: a real conflict next time. |
| `conflict` | unchanged | unchanged; the unit is under review |

- **Dependency at acknowledgement.** A dependent unit (assessment, geography)
  is acknowledged as `send` only if `A[d]` equals its intent context.
  Otherwise its intent stays, and it is marked `conflict`.
- **The pre-send record** is cleared for the acknowledged units.

**This removes the comparator ambiguity.** For `unchanged`, local takes `A`
whenever there is no intent, so the next comparison is exact. When there is an
intent, the intent decides. There is no case in which a local difference
without an intent survives as an apparent edit.

## 4. Unit policies

### 4.1 Assessment and identity

- An assessment intent's context is the identity as the user saw it.
- A save that replaces the identity also carries an assessment unit (D0 §4.4):
  the user's own, or an explicit clear chosen by the identity writer at the
  time of the edit.

### 4.2 Point and geography

- A geography intent's context is the point it was decided for. The dialog
  already remembers which coordinates produced a country lookup
  (`ui/observation_details_dialog.py:4155`).
- A move creates a point intent, and a geography intent with that point as its
  context.

### 4.3 Identity evidence

- Intents and bases hold the wire identity (the name and the complete tuple,
  with `raw` exactly as received).
- The local proof projection is separate and is never an intent value.
- First import and update share one projection, which never promotes
  suggestion text into a name.

### 4.4 Visibility narrowing during review

A `visibility` intent whose value is strictly narrower than `R`, with
`R = B` (the cloud did not change the audience), is sent **alone**, even under
review.
- **`R ≠ B`:** the ordinary rules apply. A two-sided change is `conflict`; it
  is never sent, and never widens anything.
- **No intent:** a local value narrower than the cloud is not evidence of
  anything; that is `apply_remote` or `unchanged`.

## 5. Lossless apply

`apply(L, A[u])` changes only what the wire representation can carry.

- **`date`:** the wire holds the day only. Apply sets the day and **keeps the
  local time of day**. If the days are equal, local is unchanged.
- **Point:** the wire includes altitude and accuracy; local has neither, so
  apply sets the coordinates and the pair only.
- **Identity:** apply sets the wire identity. The local proof projection is
  recomputed and never replaced by a cloud value.

## 6. Migration (B2)

- **Existing linked dirty rows:** an intent for every unit whose local value
  differs from the base. The context is the current local dependencies.
- **Linked rows without a usable base:** an intent for every unit that differs
  from the remote at the first classification, plus a reconcile flag. These
  rows are classified conservatively: no `apply_remote` over a differing unit
  until it is reviewed.
- **Clean rows:** no intents.
- **Unlinked rows:** intents are irrelevant; the create path sends the row.
- **The `settings` key/value snapshots** move to the baseline table in one
  transaction, with their child sections and accepted decisions.

## 7. What the model does not cover

These stay in D0 and are checked by their own tests:
- the server's answers, receipts and replay (D0 §3, §6);
- deletion (D0 §9);
- the D1 items of D0 §14.2.

The model covers the local decision and acknowledgement rules, which B2 and C1
implement.
