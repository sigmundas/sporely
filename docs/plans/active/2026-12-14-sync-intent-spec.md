# Per-unit edit intents: the executable specification (D0 revision 5.2)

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
  - `region_id`, which is **preserve-only**: no intent, no writer, never
    sent and never under review. The server clears it on a horizontal move
    and on a country change;
  - child units: each image row and each measurement row.
- **Comparisons.** `=` is the unit's wire comparator (merge equality; the
  point's horizontal tolerance makes it non-transitive). **Every comparison
  that involves a local value, an intent value or a dependency context uses
  local projections,** so a point's cloud-only altitude and accuracy never
  look like a difference. The server compares a move exactly (D0 §5.1).
- **Intent.** A **user writer** creates it in the same SQLite transaction as
  the edit. It holds the unit, the complete new value, an intent id, and a
  **context**: the dependency values the editor showed, as local
  projections (a point's coordinates only, §4.2). There is at most one live intent per unit; a newer edit
  supersedes it.
  - **The writer receives what the editor showed**, for the unit and its
    dependencies (an editor may stay open across a pull). **If the unit's
    shown value is no longer the row's local value, the edit goes to
    review**: the user decided against a value that has since changed.
  - **An edit to a dependency** may carry **companions**: the assessment
    chosen for the new taxon, the country chosen for the new point. A
    companion's context is the new dependency value.
  - **A date edit that changes only the time of day** creates no intent: the
    wire carries only the day.
  - **Sync-owned writes** (the pull's apply, materialization, link repair,
    baseline writes) never create or change intents. They consume intents only
    through §3.4 and §3.3.
- **Classification:** one frozen record of a sync's decisions for a row: its
  base revision, the remote read, the decision of each unit, the payload, the
  intent id of each sent unit, and the review entries of its conflicts. It
  flows unchanged from `classify` through the pre-send record to the
  acknowledgement; nothing after `classify` re-reads intents to decide what
  was sent.
- **Base revision:** a per-row counter. Every acknowledgement, settlement and
  review resolution increments it; user edits do not.
- **Attempt:** the pre-send record of one save (§3.3). There is at most one
  per observation (decision b).
- **Review:** the units awaiting the user's choice. Each holds what the
  dialog shows: the cloud value (or "not read yet") and the dependency values
  the save would leave.
- **Held:** a unit whose cloud value an acknowledgement saw but did not take.
- **Pending:** a row with a live intent, an attempt, a review or a held unit,
  or a pending child. A pending row is read on the next sync. "Blocked" is a
  separate state.

## 3. Rules

`B` is the base, `L` the local value, `R` the remote value.

### 3.1 Classification of a unit

**A row with an outstanding attempt is not classified;** it waits for the
attempt's acknowledgement or settlement (§3.3).

Dependencies are classified before their dependents. The **installed value**
of a dependency is the value the save will leave on the row: its intent value
if the dependency is decided `send`, otherwise `R`.

1. **Preserve-only:** `unchanged` if `R = B`, else `apply_remote`.
2. **No intent.**
   - Under review, or `B` unknown (§6): `shared_same` if `L = R`, else
     `conflict`.
   - Otherwise: `unchanged` if `R = B`, else `apply_remote`.
3. **Intent `I`:**
   1. A dependency whose installed value differs from `I`'s context:
      `conflict`, even when `R = I.value`. The intent was decided for another
      value.
   2. `R = I.value`: `shared_same`. It converged, whatever happened.
   3. The unit is under review: `conflict`.
   4. `B` known and `R = B`: `send`.
   5. Otherwise: `conflict`.
4. **Review.** A classification with any `conflict` is **under review**. Under
   review nothing is sent except a narrowing (§4.4), and nothing is
   acknowledged except that narrowing (§3.4).

### 3.2 What a save carries

- The `send` units.
- **A replacement carries every dependent.** A replacement is a sent identity
  or a sent point that moves (`set_point`, §4.2). Each dependent travels with
  it: its live intent (a companion, even if alone it would be
  `shared_same`), otherwise the dependent's **default**: an explicit clear of
  the assessment, no country for a moved point. D0 refuses a taxon
  replacement without the assessment (§4.4) and clears an omitted country on a
  move (§5.1). By §3.1, a dependent's intent can only travel with the value
  it was decided for.
- Never `region_id`, and never an unchanged column.

### 3.3 Attempts, and outcomes that are unknown

- **Before dispatch,** in its own commit, the attempt records the
  classification's base revision, and each sent unit with its intent id (none
  for a default) and sent value. **The same commit records the
  classification's conflicts in review.**
- **A crash, a lost answer or a refusal** leaves it unresolved.
- **Before D3, an unresolved attempt is settled read-only, and only once its
  request can no longer commit.** That is the client's dispatch window after
  the record (retries included), plus the server's statement timeout, plus a
  margin. Until then the row waits. This bound is a stated pre-D3 assumption
  about the server and the proxy in front of it; D3's receipts remove it.
- **Settlement,** for each attempt unit with a live intent:
  - if the cloud value equals the intent, and the cloud's dependencies equal
    its context, the unit converges: it takes the cloud value and the intent
    is consumed;
  - otherwise it goes to review.

  A unit with no live intent is left to classification. A matching cloud
  value never proves who wrote it, so settlement never infers agreement from
  "cloud equals what we sent" (revision 5's inference is withdrawn).
- **In D3,** the server receipt makes the outcome exact (D0 §6), and the
  attempt is acknowledged by its replay.

### 3.4 Acknowledgement

Each classification has at most one acknowledgement.

- **It is ignored** if the row's base revision is no longer the
  classification's, if it names an attempt that is not the current one, or,
  for a classification that sent nothing, if an attempt is outstanding.
- **`evidence`** is the set of units the answer covers: before D3, only the
  sent units; in D3, the whole returned row. **Units outside `evidence` are
  never touched.** Where a check needs a dependency outside `evidence`, it
  uses the classification's read.
- The classification's conflicts enter review (if `begin_send` has not
  already recorded them).
- **A unit that got an intent after the classification** keeps its intent
  and its local value.

For each unit in `evidence`, with `A` its acknowledged value:

| Unit | Base | Local and intent |
|---|---|---|
| sent | `A`, unless the sent intent's dependencies (from `A`, or the read) differ from its context: then review, and nothing else changes | if the sent intent (or, for a default, no intent) is still live: consume it, and set local to `apply(L, A)` |
| under review, not sent | unchanged | unchanged |
| `A ≠` the classified read | unchanged | unchanged: no evidence the classified value still stands |
| `shared_same` | `A`; leaves review | consume the classified intent and `apply(L, A)`, only if the intent is still live and `A` equals it; with no intent, `apply(L, A)` |
| `unchanged`, `apply_remote` | `A`, if no intent exists | `apply(L, A)`, if no intent exists |

Afterwards, a unit in `evidence` with no intent, not under review, and a base
that differs from `A` is **held**; any other unit in `evidence` is no longer
held.

### 3.5 Resolving a review

The dialog shows the local value and the review entry (§2). The resolution
carries the local and cloud values the dialog showed, and **is rejected if the
row no longer holds them,** or if no classification has read the cloud value
yet.

- **Remote:** drop the intent; base and local take the shown cloud value.
- **Local:** a fresh intent for the local value, whose context is the
  dependency values the dialog showed; the base takes the shown cloud value,
  so the next sync sends the local value, or conflicts again if the cloud has
  moved since.

A unit also leaves review by itself when both sides converge (§3.1).

## 4. Unit policies

### 4.1 Assessment and identity

- An assessment intent's context is the identity the editor showed.
- A taxon replacement carries the assessment (§3.2): the user's companion,
  otherwise an explicit clear, as the web clears it on a free-text
  reidentification.
- A live assessment intent decided for another taxon conflicts (§3.1), and
  holds the new identity with it: there are no writes beside manual work.

### 4.2 Point and geography

- A geography intent's context is the **coordinates** of the point the editor
  showed, compared with the merge tolerance; a provenance change is not a
  move. The dialog already remembers which coordinates produced a country
  lookup (`ui/observation_details_dialog.py:4155`).
- **A sent point is one of two operations** (D0 §5.1, §5.2):
  - **`annotate_point`** when its coordinates equal the cloud's within the
    merge tolerance: it carries the pair at the cloud's exact coordinates,
    and the server keeps the coordinates, altitude, accuracy and geography.
    The server refuses it if the point has moved.
  - **`set_point`** otherwise: a move or a clear, with the desktop's NULL
    altitude and accuracy. It is a replacement (§3.2).
- Because contexts compare local projections, editing the country of a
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

Under review, a `visibility` intent is sent **alone** only when:
- its decision is `send` (so `R = B` literally, and it is not under review);
- its value is strictly narrower than `R`.

Its acknowledgement settles only visibility (§3.4). Outside review,
visibility is an ordinary unit. A local narrower value without an intent is
evidence of nothing.

## 5. Lossless apply

`apply(L, A)` changes only what the wire carries:

- **`date`:** the day only. The local time of day is kept. If the days are
  equal, local is unchanged.
- **Point:** coordinates and the pair only. Local holds no altitude or
  accuracy.
- **Identity:** the wire identity. The proof projection is recomputed locally.

## 6. Migration (B2)

`migrate()` in the model is the executable rule. Migration never invents an
edit and never discards one:

- **A linked row whose base is missing or unusable** gets the base `UNKNOWN`.
  Its first classification sends every unit whose local and remote
  projections differ to review (§3.1). Nothing is sent and nothing is applied
  until the user decides.
- **A linked row with a usable base:** each unit whose local projection
  differs from the base goes to review once (a legacy dirty row, or a row
  stamped synced over an in-flight edit, the B4 scenario). A difference that
  disappears under projection, such as a time of day, media-only dirtiness or
  the point's cloud-only members, is not a difference.
- **Preserve-only units** never go to review.
- **Clean rows:** no intents, no review.
- **Unlinked rows:** the create path sends them.
- **The `settings` key/value snapshots** move to the baseline table in one
  transaction, with their child sections and accepted decisions (a B2 test,
  outside the model).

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
- **Revision 5.1 challenge** (Codex `gpt-6.2-astra`, 2026-12-14): the oracle
  was held. Every finding below was reproduced on the 5.1 model before
  revision 5.2 fixed it, and each is now a named test in
  `test_intent_model.py`.

  | Finding | Rule in 5.2 | Test |
  |---|---|---|
  | 1. A pull acknowledgement had no guard; a delayed one lowered the base, and a narrowing intent then widened the web's private choice | every acknowledgement checks its classification's base revision (§3.4) | `test_a_delayed_pull_acknowledgement_is_ignored`, `test_out_of_order_classifications_acknowledge_only_the_first` |
  | 2. `begin_send` read the current intents; an edit between `payload` and `begin_send` was consumed | one frozen classification (§2) | `test_an_edit_between_classification_and_the_pre_send_record_is_never_consumed` |
  | 3. An unanswered write could land after read-only settlement, undoing the user's choice | settlement waits for the dispatch window, statement timeout and margin (§3.3) | `test_an_attempt_is_not_settled_while_its_request_could_still_commit` |
  | 4. "Travels together" compared the context with the old remote taxon; a replacement could omit the assessment | dependencies against the installed value (§3.1); a replacement carries every dependent (§3.2) | `test_an_assessment_decided_for_the_old_taxon_never_travels_with_the_new_one`, `test_a_taxon_replacement_clears_the_assessment_by_default` |
  | 5. A review consumed a companion before its parent moved; a lost narrowing answer lost the conflicts | under review only the narrowing is acknowledged (§3.1, §3.4); conflicts recorded with the attempt (§3.3) | `test_a_review_never_consumes_a_companion_before_its_parent_moves`, `test_a_conflict_is_recorded_before_the_narrowing_is_dispatched` |
  | 6. A provenance edit erased the phone's altitude and accuracy; the server kept the region on a country change and compared moves with a tolerance | `annotate_point` (§4.2); the simulated server follows D0 §5 | `test_a_provenance_edit_keeps_the_phone_altitude_and_accuracy`, `test_a_country_change_clears_the_region`, `test_the_server_compares_a_move_exactly` |
  | 7. A stale editor or dialog authorised a change the user never saw | the writer compares the shown value (§2); resolutions carry the shown values (§3.5) | `test_an_editor_left_open_across_a_pull_never_overwrites_the_value_it_did_not_show`, `test_a_stale_review_dialog_is_rejected` |
  | No executable migration | `migrate()` (§6) | the migration tests |
  | A preserve-only unit entered review | §3.1 rule 1 | `test_a_preserve_only_unit_never_enters_review` |
  | An unknown base compared full points | local projections (§2) | `test_a_missing_base_compares_local_projections` |
  | Held cloud values left the row clean | held units keep it pending (§3.4) | `test_a_cloud_only_change_held_by_a_review_keeps_the_row_pending_and_lands_after_the_choice` |
  | The acknowledgement's dependency check fell back to `None` | it falls back to the classified read (§3.4) | `test_the_acknowledgement_takes_an_omitted_dependency_from_the_read` |
  | `shared_same` consumed an intent the answer did not equal | §3.4 table | `test_a_converged_intent_is_consumed_only_by_an_answer_equal_to_it` |

  Test gaps closed: `_row_for` honours `local` without an intent; synthetic
  attempts carry their own intent ids; the enumeration adds unknown bases and
  reviews, and checks decisions and outcomes separately, each against three
  mutants; new cases cover out-of-order classifications, review plus
  narrowing plus a lost answer, and dependency edits on both sides of the
  pre-send record. The B2 revert e2e test also checks the cloud value and that
  the review survives later syncs.

  Child units and identity projections stay C1 obligations with their own
  tests (§7), including retaining the local proven concept after
  `preserved_unresolved`.
